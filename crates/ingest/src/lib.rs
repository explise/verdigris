//! verdigris-ingest — records → Parquet → object store, plus the manifest write.
//!
//! The rolling *policy* lives in core (`Batcher`); this crate does the encoding
//! and the actual `put`s through the `object_store` seam, so it runs unchanged
//! against local fs, in-memory, or S3/MinIO.

pub mod encode;
pub mod generate;
pub mod otlp;
pub mod phases;
use phases::{IngestPhase, IngestPhaseMetrics, PhaseTimer};
pub mod schema;
pub mod wire;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use anyhow::Context;
use object_store::path::Path as ObjPath;
// 0.13 moved put/get/delete into the ObjectStoreExt convenience trait.
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, UpdateVersion};
use verdigris_core::batch::{BatchPolicy, Batcher, LogRecord};
use verdigris_core::clock::{Clock, SimClock};
use verdigris_core::config::RoutingConfig;
use verdigris_core::manifest::{DataFile, Manifest, Predicate, TrigramIndex};
use verdigris_core::model::Tier;

pub use encode::FileStats;

/// Bounded retries for an optimistic manifest commit before giving up under
/// sustained contention. Generous: real contention resolves in 1–2 rounds.
const MAX_COMMIT_RETRIES: usize = 16;

/// How long a file retired by compaction stays readable before it is deleted.
///
/// This is the safety window for a reader that already loaded the old manifest
/// and is still scanning the old Parquet file when the new manifest commits.
/// An hour is deliberately generous: the storage cost of a few compacted files
/// for one extra hour is negligible next to turning an in-flight query into a
/// mid-scan `NotFound`. Callers can override it through [`Ingestor::with_retired_grace_ms`].
pub const DEFAULT_RETIRED_GRACE_MS: u64 = 60 * 60 * 1_000;

/// Outcome of an optimistic (compare-and-swap) manifest commit.
#[derive(Debug, PartialEq, Eq)]
enum CommitOutcome {
    /// The manifest was written; our version was current.
    Committed,
    /// Another writer committed first — our base version is stale; reload & retry.
    Conflict,
}

fn tier_dir(tier: Tier) -> &'static str {
    match tier {
        Tier::Hot => "hot",
        Tier::Warm => "warm",
        Tier::Cold => "cold",
    }
}

/// FNV-1a 64-bit hex of a byte slice. Used to name data files by content so two
/// writers never collide on an object path (the counter-based scheme did): same
/// content → same name (idempotent), different content → different name. No RNG,
/// so it stays deterministic for simulation.
fn content_hash(bytes: &[u8]) -> String {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{h:016x}")
}

/// The leaf remains content-addressed for cache and tail compatibility. A
/// compaction advances the namespace before retiring any inputs. No subsequent
/// append can publish a new reference in an older namespace.
fn part_path(table: &str, tier: Tier, generation: u64, leaf: &str) -> String {
    format!("{}/{}/g{generation}/{leaf}", table, tier_dir(tier))
}

/// Accept the writer's original flat keys and the current generation subdirectory.
fn staged_part<'a>(file: &'a DataFile, table: &str) -> anyhow::Result<(&'a str, Option<u64>)> {
    anyhow::ensure!(
        file.is_ingest_part() && file.is_immutable_key(),
        "expected an immutable ingest part: {}",
        file.path
    );
    let prefix = format!("{}/{}/", table, tier_dir(file.tier));
    let relative = file
        .path
        .strip_prefix(&prefix)
        .context("staged part belongs to another table or tier")?;
    match relative.split_once('/') {
        None => Ok((relative, None)),
        Some((dir, leaf)) => {
            let generation = dir
                .strip_prefix('g')
                .and_then(|n| n.parse().ok())
                .context("invalid staged part generation")?;
            anyhow::ensure!(
                !leaf.contains('/') && dir == format!("g{generation}"),
                "invalid staged part path"
            );
            Ok((leaf, Some(generation)))
        }
    }
}

fn live_parts(manifest: &Manifest) -> HashMap<(Tier, &str), &str> {
    manifest
        .files
        .iter()
        .filter(|f| f.is_ingest_part() && f.is_immutable_key())
        .filter_map(|f| Some(((f.tier, f.path.rsplit('/').next()?), f.path.as_str())))
        .collect()
}

/// Uploads in this process can share the observed namespace. The authoritative
/// manifest CAS still checks every part. A newer generation can inherit live
/// parts from older generations, but cannot publish any new ones there.
struct UploadLayout {
    generation: u64,
    inherited: [HashMap<String, String>; 3],
}

impl UploadLayout {
    fn new(table: &str, manifest: &Manifest) -> Self {
        let mut inherited: [HashMap<String, String>; 3] = Default::default();
        for ((tier, leaf), path) in live_parts(manifest) {
            if path != part_path(table, tier, manifest.compaction_gen, leaf) {
                inherited[tier.index()].insert(leaf.to_owned(), path.to_owned());
            }
        }
        Self {
            generation: manifest.compaction_gen,
            inherited,
        }
    }
}

fn file_from_stats(path: String, bytes: u64, tier: Tier, stats: encode::FileStats) -> DataFile {
    let mut file = DataFile {
        path,
        bytes,
        rows: stats.rows,
        min_ts: stats.min_ts,
        max_ts: stats.max_ts,
        tier,
        services: stats.services,
        levels: stats.levels,
        minute_summary: None,
        message_trigrams: Some(stats.message_trigrams),
        row_groups: stats.row_groups,
        row_group_trigrams: Some(stats.row_group_trigrams),
    };
    file.minute_summary = stats
        .minute_counts
        .and_then(|counts| verdigris_core::minute::MinuteSummary::for_file(&file, counts));
    file
}

#[cfg(test)]
type BeforeCompactionCommit =
    Box<dyn FnOnce() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + Send>;

/// Writes a single logical table's data + manifest to an object store.
pub struct Ingestor {
    upload_layout: tokio::sync::Mutex<Option<Arc<UploadLayout>>>,
    minute_summaries: bool,
    store: Arc<dyn ObjectStore>,
    table: String,
    /// Time seam for retirement/reclamation stamps. Production wires `RealClock`;
    /// tests and simulation keep the default `SimClock`, so a compaction never
    /// reads wall time directly from this crate.
    clock: Arc<dyn Clock>,
    phase_metrics: Option<Arc<IngestPhaseMetrics>>,
    /// Grace period between retiring a compacted-away file and deleting it.
    retired_grace_ms: u64,
    #[cfg(test)]
    before_compaction_commit: std::sync::Mutex<Option<BeforeCompactionCommit>>,
}

impl Ingestor {
    pub fn new(store: Arc<dyn ObjectStore>, table: impl Into<String>) -> Self {
        Self {
            upload_layout: Default::default(),
            store,
            minute_summaries: false,
            table: table.into(),
            clock: Arc::new(SimClock::default()),
            phase_metrics: None,
            retired_grace_ms: DEFAULT_RETIRED_GRACE_MS,
            #[cfg(test)]
            before_compaction_commit: std::sync::Mutex::new(None),
        }
    }

    /// Supply the `Clock` seam used to stamp and expire retired files.
    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    pub fn with_phase_metrics(mut self, metrics: Arc<IngestPhaseMetrics>) -> Self {
        self.phase_metrics = Some(metrics);
        self
    }

    fn phase_timer(&self, phase: IngestPhase) -> Option<PhaseTimer<'_>> {
        self.phase_metrics
            .as_ref()
            .map(|metrics| metrics.timer(self.clock.as_ref(), phase))
    }

    /// Override how long retired files remain readable before reclamation.
    pub fn with_retired_grace_ms(mut self, grace_ms: u64) -> Self {
        self.retired_grace_ms = grace_ms;
        self
    }

    pub fn with_minute_summaries(mut self, enabled: bool) -> Self {
        self.minute_summaries = enabled;
        self
    }

    fn manifest_path(&self) -> ObjPath {
        ObjPath::from(format!("{}/_metadata/manifest.json", self.table))
    }

    fn trigrams_path(&self) -> ObjPath {
        ObjPath::from(format!("{}/_metadata/trigrams.json", self.table))
    }

    /// Load the trigram sidecar, or an empty one if it does not exist yet.
    ///
    /// Only queries carrying a text predicate need this; everything else reads
    /// the manifest alone and never pays for it. A missing or unreadable sidecar
    /// is not an error — it yields an empty index, which means "no text pruning",
    /// the conservative direction.
    pub async fn load_trigrams(&self) -> anyhow::Result<TrigramIndex> {
        match self.store.get(&self.trigrams_path()).await {
            Ok(res) => {
                let bytes = res.bytes().await.context("reading trigram sidecar")?;
                Ok(serde_json::from_slice(&bytes).unwrap_or_default())
            }
            Err(object_store::Error::NotFound { .. }) => Ok(TrigramIndex::default()),
            Err(e) => Err(e).context("loading trigram sidecar"),
        }
    }

    /// Load the manifest with trigram sets attached. Use this only for queries
    /// with a `MessageContains` predicate; [`Self::load_manifest`] is the cheap
    /// path everything else should take.
    pub async fn load_manifest_with_trigrams(&self) -> anyhow::Result<Manifest> {
        let mut m = self.load_manifest().await?;
        m.hydrate_trigrams(&self.load_trigrams().await?);
        Ok(m)
    }

    /// Load the manifest, fetching the trigram sidecar only if `preds` can
    /// actually use it.
    ///
    /// One decision point rather than a judgement call at every query site —
    /// the same reasoning that makes `select_files` the single pruning choke
    /// point. Forgetting to hydrate is not a correctness bug (unhydrated
    /// trigrams simply never prune) but it is a silent performance cliff, and
    /// silent is the part worth designing out.
    pub async fn load_manifest_for(&self, preds: &[Predicate]) -> anyhow::Result<Manifest> {
        let needs_text = preds
            .iter()
            .any(|p| matches!(p, Predicate::MessageContains(_)));
        if needs_text {
            self.load_manifest_with_trigrams().await
        } else {
            self.load_manifest().await
        }
    }

    /// Merge `add` into the sidecar and write it back.
    ///
    /// Deliberately a plain put with no compare-and-swap. Entries are keyed by
    /// file path and data files are immutable, so two writers can only ever add
    /// disjoint or identical entries — there is no value to lose. The cost of a
    /// lost race is a missing entry, which means "does not prune", which is safe.
    /// Writing this *before* the manifest commit keeps that true: a sidecar can
    /// run ahead of the manifest (harmless orphans) but should not lag it.
    async fn merge_trigrams(&self, add: &TrigramIndex) -> anyhow::Result<()> {
        if add.is_empty() {
            return Ok(());
        }
        let mut idx = {
            let _timer = self.phase_timer(IngestPhase::TrigramGetDecode);
            self.load_trigrams().await?
        };
        {
            let _timer = self.phase_timer(IngestPhase::TrigramInsert);
            for (path, set) in &add.by_path {
                idx.insert(path.clone(), set.clone());
            }
            for (path, sets) in &add.row_groups_by_path {
                idx.insert_row_groups(path.clone(), sets.clone());
            }
        }
        let bytes = {
            let _timer = self.phase_timer(IngestPhase::TrigramSerialize);
            serde_json::to_vec(&idx).context("serializing trigram sidecar")?
        };
        {
            let _timer = self.phase_timer(IngestPhase::TrigramPut);
            self.store
                .put(&self.trigrams_path(), bytes.into())
                .await
                .context("writing trigram sidecar")?;
        }
        Ok(())
    }

    /// Drop sidecar entries whose files are no longer in `manifest`.
    ///
    /// Only safe to call after the manifest naming those files is committed —
    /// see the call site in `compact_bounded`.
    async fn prune_trigrams(&self, manifest: &Manifest) -> anyhow::Result<()> {
        let mut idx = self.load_trigrams().await?;
        // Both maps, not just `len()` (which counts file-level entries only) — a
        // sidecar carrying row-group entries for retired paths would otherwise
        // never be rewritten and would grow without bound.
        let before = (idx.by_path.len(), idx.row_groups_by_path.len());
        idx.retain_paths(manifest);
        if (idx.by_path.len(), idx.row_groups_by_path.len()) == before {
            return Ok(());
        }
        let bytes = serde_json::to_vec(&idx).context("serializing trigram sidecar")?;
        self.store
            .put(&self.trigrams_path(), bytes.into())
            .await
            .context("writing trigram sidecar")?;
        Ok(())
    }

    /// Load the table manifest, or an empty one if the table is new.
    pub async fn load_manifest(&self) -> anyhow::Result<Manifest> {
        Ok(self.load_manifest_versioned().await?.0)
    }

    /// Load the manifest together with its object version (ETag/version id) so a
    /// later [`Self::commit_manifest`] can compare-and-swap against it. A new table
    /// yields `(empty, None)`.
    async fn load_manifest_versioned(&self) -> anyhow::Result<(Manifest, Option<UpdateVersion>)> {
        let read_timer = self.phase_timer(IngestPhase::ManifestRead);
        match self.store.get(&self.manifest_path()).await {
            Ok(res) => {
                let version = Some(UpdateVersion {
                    e_tag: res.meta.e_tag.clone(),
                    version: res.meta.version.clone(),
                });
                let bytes = res.bytes().await.context("reading manifest")?;
                drop(read_timer);
                let _decode_timer = self.phase_timer(IngestPhase::ManifestDecode);
                let m = serde_json::from_slice(&bytes).context("parsing manifest")?;
                Ok((m, version))
            }
            Err(object_store::Error::NotFound { .. }) => Ok((Manifest::new(&self.table), None)),
            Err(e) => Err(e).context("loading manifest"),
        }
    }

    /// Optimistic (compare-and-swap) manifest commit. `base` is the version the
    /// manifest was loaded at: `None` means "create — must not already exist";
    /// `Some(v)` means "update only if still at `v`". A lost race returns
    /// [`CommitOutcome::Conflict`] (reload & retry) instead of silently clobbering
    /// a concurrent writer. Backends without conditional-put support fall back to a
    /// plain put (last-write-wins), which is safe under the single-writer role.
    async fn commit_manifest(
        &self,
        manifest: &Manifest,
        base: Option<UpdateVersion>,
    ) -> anyhow::Result<CommitOutcome> {
        let bytes = {
            let _timer = self.phase_timer(IngestPhase::ManifestSerialize);
            serde_json::to_vec_pretty(manifest).context("serializing manifest")?
        };
        if let Some(metrics) = &self.phase_metrics {
            metrics
                .manifest_payload_bytes
                .fetch_add(bytes.len() as u64, std::sync::atomic::Ordering::Relaxed);
        }
        let mode = match base {
            Some(v) => PutMode::Update(v),
            None => PutMode::Create,
        };
        let opts = PutOptions {
            mode,
            ..Default::default()
        };
        let put = {
            let _timer = self.phase_timer(IngestPhase::ManifestPut);
            self.store
                .put_opts(&self.manifest_path(), bytes.clone().into(), opts)
                .await
        };
        match put {
            Ok(_) => Ok(CommitOutcome::Committed),
            // Another writer got there first (Update precondition failed, or Create
            // found an existing object).
            Err(object_store::Error::Precondition { .. })
            | Err(object_store::Error::AlreadyExists { .. }) => {
                if let Some(metrics) = &self.phase_metrics {
                    metrics
                        .manifest_cas_conflicts
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                Ok(CommitOutcome::Conflict)
            }
            // Backend can't do conditional puts (some local stores): fall back to a
            // plain put. Correct under the single-writer deployment model.
            Err(object_store::Error::NotImplemented { .. }) => {
                self.store
                    .put(&self.manifest_path(), bytes.into())
                    .await
                    .context("writing manifest (no-CAS fallback)")?;
                Ok(CommitOutcome::Committed)
            }
            Err(e) => Err(e).context("committing manifest"),
        }
    }

    async fn upload_layout(&self) -> anyhow::Result<Arc<UploadLayout>> {
        let mut cached = self.upload_layout.lock().await;
        if let Some(layout) = cached.as_ref() {
            return Ok(layout.clone());
        }
        let manifest = self.load_manifest().await?;
        let layout = Arc::new(UploadLayout::new(&self.table, &manifest));
        *cached = Some(layout.clone());
        Ok(layout)
    }

    /// Append already-written data files to the manifest under optimistic
    /// concurrency: load → merge (skipping any path already present, so a retry or
    /// a content-hash duplicate can't double-count) → commit; retry on conflict.
    async fn append_files(&self, files: &[DataFile]) -> anyhow::Result<Vec<DataFile>> {
        if files.is_empty() {
            return Ok(Vec::new());
        }

        for _ in 0..MAX_COMMIT_RETRIES {
            let (mut manifest, base) = {
                let _timer = self.phase_timer(IngestPhase::ManifestLoad);
                self.load_manifest_versioned().await?
            };
            // Refresh from the GET already required by publication. Holding a
            // stale hint only changes where the writer stages its bytes.
            {
                let mut cached = self.upload_layout.lock().await;
                if cached
                    .as_ref()
                    .is_none_or(|old| old.generation < manifest.compaction_gen)
                {
                    *cached = Some(Arc::new(UploadLayout::new(&self.table, &manifest)));
                }
            }
            let mut resolved = Vec::with_capacity(files.len());
            let active = live_parts(&manifest);
            let mut restaged = Vec::new();
            for file in files {
                let (leaf, generation) = staged_part(file, &self.table)?;
                anyhow::ensure!(
                    generation.is_none_or(|g| g <= manifest.compaction_gen),
                    "staged part is from a future generation"
                );
                if let Some(&live) = active.get(&(file.tier, leaf)) {
                    let mut existing = file.clone();
                    existing.rebind_path(live);
                    resolved.push(existing);
                    continue;
                }

                let target = part_path(&self.table, file.tier, manifest.compaction_gen, leaf);
                let mut next = file.clone();
                if generation != Some(manifest.compaction_gen) {
                    // A compaction won between upload and publish. Only this
                    // namespace can become newly live in the CAS below. If a
                    // concurrent sweep already removed the staged source, fail
                    // before acknowledging: replaying the upload is safe.
                    self.store
                        .copy(
                            &ObjPath::from(file.path.clone()),
                            &ObjPath::from(target.clone()),
                        )
                        .await
                        .with_context(|| {
                            format!(
                                "restaging {} after compaction; retry ingest if the source expired",
                                file.path
                            )
                        })?;
                    next.rebind_path(&target);
                    restaged.push(file.path.clone());
                }
                resolved.push(next);
            }
            drop(active);

            let mut additions = Vec::new();
            let mut seen: HashSet<&str> = manifest
                .files
                .iter()
                .map(|file| file.path.as_str())
                .collect();
            for file in &resolved {
                if seen.insert(&file.path) {
                    additions.push(file.clone());
                }
            }
            if additions.is_empty() {
                return Ok(resolved);
            }
            let mut incoming = TrigramIndex::default();
            for file in &additions {
                if let Some(t) = &file.message_trigrams {
                    incoming.insert(file.path.clone(), t.clone());
                }
            }
            {
                let _timer = self.phase_timer(IngestPhase::TrigramMerge);
                self.merge_trigrams(&incoming).await?;
            }
            manifest.files.extend(additions);
            // Restaging a first-time upload can leave its old physical key
            // otherwise untracked. Stale namespaces can only stay live if they
            // already appear in this snapshot, which retire() checks.
            manifest.retire(restaged, self.clock.now_millis());
            verdigris_core::minute::MinuteSummary::cap_manifest(&mut manifest.files);
            let outcome = {
                let _timer = self.phase_timer(IngestPhase::ManifestCas);
                self.commit_manifest(&manifest, base).await?
            };
            if outcome == CommitOutcome::Committed {
                return Ok(resolved);
            }
        }
        anyhow::bail!("manifest commit failed after {MAX_COMMIT_RETRIES} retries under contention")
    }

    /// Encode one batch to Parquet and write it under a content-addressed name;
    /// returns its manifest entry. The name derives from the bytes, so concurrent
    /// writers never collide on a path.
    async fn write_file(
        &self,
        records: &[LogRecord],
        tier: Tier,
        layout: &UploadLayout,
    ) -> anyhow::Result<DataFile> {
        let (bytes, stats, path) = {
            let _timer = self.phase_timer(IngestPhase::Encode);
            let (bytes, stats) =
                encode::encode_parquet_with_minute_summaries(records, self.minute_summaries)?;
            let leaf = format!("part-{}.parquet", content_hash(&bytes));
            let path = layout.inherited[tier.index()]
                .get(&leaf)
                .cloned()
                .unwrap_or_else(|| part_path(&self.table, tier, layout.generation, &leaf));
            (bytes, stats, path)
        };
        let len = bytes.len() as u64;
        {
            let _timer = self.phase_timer(IngestPhase::ObjectPut);
            self.store
                .put(&ObjPath::from(path.clone()), bytes.into())
                .await
                .with_context(|| format!("writing {path}"))?;
        }
        Ok(file_from_stats(path, len, tier, stats))
    }

    /// Ingest a stream of records: route each by severity (`routing`) to a
    /// hot/warm/cold tier prefix, batch per tier by `policy`, roll Parquet files,
    /// and commit them to the manifest. Returns the files written this call.
    ///
    /// Per-tier batchers and a fixed tier iteration order keep this deterministic
    /// (no HashMap ordering) — simulation-stable.
    ///
    /// Concurrency: data files are content-addressed (collision-free across
    /// writers) and written *before* the manifest is touched; the manifest append
    /// is then an optimistic compare-and-swap that retries on conflict. So multiple
    /// writers to one table no longer race — a lost commit is retried, never
    /// silently dropped. (Full Apache Iceberg commits — snapshots, partition specs
    /// — remain future work; this is optimistic concurrency on the JSON catalog.)
    pub async fn ingest(
        &self,
        records: impl IntoIterator<Item = LogRecord>,
        routing: &RoutingConfig,
        policy: BatchPolicy,
    ) -> anyhow::Result<Vec<DataFile>> {
        let written = self.write_batches(records, routing, policy).await?;
        self.append_files(&written).await
    }

    /// Phase 1 of [`Self::ingest`]: route, batch, encode, and PUT using the observed
    /// compaction generation, without updating the manifest.
    ///
    /// Split out from the commit because this is the expensive half (measured at
    /// ~13.3 ms/MiB of ZSTD + Arrow + bloom-filter work, versus ~9 ms for a
    /// commit) and, unlike the commit, it needs no mutual exclusion: data files
    /// are content-addressed, so two writers encoding the same records produce
    /// the same path and the same bytes, and writers encoding different records
    /// cannot collide. A caller may therefore run this concurrently and serialize
    /// only [`Self::commit_files`].
    ///
    /// Callers that do so must accept the pre-existing failure mode: files land
    /// in the store before the manifest references them, so a commit that never
    /// happens leaves orphaned objects. That is true of [`Self::ingest`] as well
    /// — the split does not introduce it.
    ///
    /// Per-tier batchers and a fixed tier iteration order keep this deterministic
    /// (no HashMap ordering) — simulation-stable.
    pub async fn write_batches(
        &self,
        records: impl IntoIterator<Item = LogRecord>,
        routing: &RoutingConfig,
        policy: BatchPolicy,
    ) -> anyhow::Result<Vec<DataFile>> {
        let mut records = records.into_iter().peekable();
        if records.peek().is_none() {
            return Ok(Vec::new());
        }
        let layout = self.upload_layout().await?;
        let mut batchers = [
            Batcher::new(policy),
            Batcher::new(policy),
            Batcher::new(policy),
        ];
        let mut written = Vec::new();

        for record in records {
            let tier = routing.tier_for(record.level);
            let i = tier.index();
            if batchers[i].push(record) {
                let batch = batchers[i].take();
                written.push(self.write_file(&batch, tier, &layout).await?);
            }
        }
        // Flush leftover batches in fixed hot→cold order.
        for tier in Tier::ALL {
            let i = tier.index();
            if !batchers[i].is_empty() {
                let batch = batchers[i].take();
                written.push(self.write_file(&batch, tier, &layout).await?);
            }
        }

        Ok(written)
    }

    /// Phase 2 of [`Self::ingest`]: publish already-written files to the manifest
    /// (and the trigram sidecar).
    ///
    /// This is the part that genuinely needs serializing. It is a read-modify-write
    /// of one `manifest.json` guarded by an optimistic CAS, so concurrent callers
    /// are *correct* but waste work: each conflict costs a reload and a retry, and
    /// `MAX_COMMIT_RETRIES` conflicts in a row is a hard error. A single process
    /// should hold its own lock around this call and let the CAS handle only the
    /// cross-replica case it was designed for.
    pub async fn commit_files(&self, files: &[DataFile]) -> anyhow::Result<()> {
        self.append_files(files).await.map(|_| ())
    }

    /// Compaction: merge each tier's many small Parquet files into fewer files of
    /// ~`target_bytes`, then update the manifest and retire the old objects.
    ///
    /// This is the difference between a toy and a usable system: streaming ingest
    /// produces millions of tiny files that wreck scan speed and waste the Glacier
    /// per-object tax. Bins are formed in manifest order and tiers iterated in a
    /// fixed order, so the operation is deterministic. The manifest is rewritten
    /// to point at the new files *before* old objects become reclaimable
    /// (crash-safer).
    pub async fn compact(&self, target_bytes: u64) -> anyhow::Result<Vec<CompactionReport>> {
        Ok(self.compact_bounded(target_bytes, usize::MAX).await?.0)
    }

    /// Delete files whose retirement grace period has elapsed. Returns how many
    /// objects were removed.
    ///
    /// Called automatically at the start of each compaction pass and after a
    /// successful commit, so the background scheduler reclaims space without a
    /// separate operator job. It is public because a node that is not compacting
    /// right now still needs to drain expired tombstones.
    ///
    /// Reclamation never touches `manifest.files`. It only removes entries from
    /// `manifest.retired`, i.e. paths compaction already stopped referencing, so
    /// a stale/racing caller cannot delete live data.
    pub async fn reclaim_retired(&self, grace_ms: u64) -> anyhow::Result<usize> {
        let now = self.clock.now_millis();
        for _ in 0..MAX_COMMIT_RETRIES {
            let (mut manifest, base) = self.load_manifest_versioned().await?;
            // Old writers could leave a live part in both lists. Drop that
            // stale retirement record without ever issuing a DELETE for it.
            let live: HashSet<&str> = manifest.files.iter().map(|f| f.path.as_str()).collect();
            let before = manifest.retired.len();
            manifest.retired.retain(|r| !live.contains(r.path.as_str()));
            let repaired = manifest.retired.len() != before;
            let expired = manifest.expired_retired(now, grace_ms);
            if expired.is_empty() {
                if repaired
                    && self.commit_manifest(&manifest, base).await? == CommitOutcome::Conflict
                {
                    continue;
                }
                return Ok(0);
            }

            // Delete first, then commit the smaller tombstone list. If the commit
            // loses a CAS race, the next round re-reads and retries; a delete is
            // idempotent and `NotFound` is success for our purpose. Keeping a
            // tombstone when its delete failed is deliberate: a later run retries
            // rather than leaking the object with no record of it.
            let mut deleted: HashSet<String> = HashSet::new();
            for r in &expired {
                match self.store.delete(&ObjPath::from(r.path.clone())).await {
                    Ok(()) | Err(object_store::Error::NotFound { .. }) => {
                        deleted.insert(r.path.clone());
                    }
                    Err(e) => {
                        tracing::warn!(path = %r.path, error = %e, "retired-file delete failed; will retry");
                    }
                }
            }
            if deleted.is_empty() {
                return Ok(0);
            }
            manifest.retired.retain(|r| !deleted.contains(&r.path));
            if self.commit_manifest(&manifest, base).await? == CommitOutcome::Committed {
                // Retired tombstones are gone from the manifest; drop their
                // sidecar entries now so the text index shrinks with the files.
                let _ = self.prune_trigrams(&manifest).await;
                return Ok(deleted.len());
            }
            // Conflict: another writer changed the manifest. Reload and retry; the
            // objects deleted above are already unreferenced by any live file.
        }
        anyhow::bail!(
            "retired-file reclamation failed after {MAX_COMMIT_RETRIES} retries under contention"
        )
    }

    /// One bounded compaction pass: merges at most ~`max_merge_files` source files
    /// (across tiers), commits under CAS, and returns `(reports, more)` where
    /// `more` is true if mergeable files were left for a later pass because the
    /// budget was reached. This bounds how long a single pass holds the ingest
    /// lock; the scheduler runs repeated passes (releasing the lock between them)
    /// to drain a large backlog. `max_merge_files == usize::MAX` reproduces a full
    /// single-pass compaction (what the CLI `compact` does).
    pub async fn compact_bounded(
        &self,
        target_bytes: u64,
        max_merge_files: usize,
    ) -> anyhow::Result<(Vec<CompactionReport>, bool)> {
        // Drain tombstones whose grace period has elapsed. Best-effort: a failed
        // reclaim must not block the merge work that this pass exists to do.
        if let Err(e) = self.reclaim_retired(self.retired_grace_ms).await {
            tracing::warn!(error = %e, "retired-file reclamation before compaction failed");
        }

        for _ in 0..MAX_COMMIT_RETRIES {
            let prepared = self
                .prepare_compaction(target_bytes, max_merge_files)
                .await?;
            if let Some(outcome) = self.publish_compaction(prepared).await? {
                if let Err(e) = self.reclaim_retired(self.retired_grace_ms).await {
                    tracing::warn!(error = %e, "post-compaction reclamation failed");
                }
                return Ok(outcome);
            }
        }
        anyhow::bail!("compaction inputs changed after {MAX_COMMIT_RETRIES} attempts")
    }

    /// Build immutable outputs before acquiring the writer lock.
    pub async fn prepare_compaction(
        &self,
        target_bytes: u64,
        max_merge_files: usize,
    ) -> anyhow::Result<PreparedCompaction> {
        let manifest = self.load_manifest().await?;
        let generation = manifest.compaction_gen;
        let mut new_files: Vec<DataFile> = Vec::new();
        let mut to_retire: Vec<String> = Vec::new();
        let mut reports: Vec<CompactionReport> = Vec::new();
        // Per-pass merge budget: once reached, remaining mergeable bins are
        // deferred (kept as-is) and `more` signals the scheduler to run again.
        let mut merged_this_pass = 0usize;
        let mut more = false;

        for tier in Tier::ALL {
            let tier_files: Vec<DataFile> = manifest
                .files
                .iter()
                .filter(|f| f.tier == tier)
                .cloned()
                .collect();
            if tier_files.is_empty() {
                continue;
            }
            let before = tier_files.len();
            let mut after = 0usize;
            let mut merged = 0usize;
            let mut seq = 0usize;

            for bin in bin_by_bytes(&tier_files, target_bytes) {
                if bin.len() <= 1 {
                    // Already big enough on its own — leave it untouched.
                    new_files.push(bin[0].clone());
                    after += 1;
                    continue;
                }
                // Budget reached: defer this (and every subsequent) mergeable
                // bin to a later pass so one pass can't hold the lock too long.
                // Always merge at least one bin so every pass makes progress.
                if merged_this_pass > 0 && merged_this_pass + bin.len() > max_merge_files {
                    more = true;
                    for f in &bin {
                        new_files.push(f.clone());
                    }
                    after += bin.len();
                    continue;
                }
                // Stream the bin through one Parquet writer: fetch → decode →
                // encode, a batch at a time, folding the manifest stats as we
                // go. Peak memory is one batch plus the encoder's in-progress
                // row group, NOT the bin's whole decompressed size — see
                // `MergeWriter` (issue #13).
                let mut w = encode::MergeWriter::new(schema::log_schema())?
                    .with_minute_summaries(self.minute_summaries);
                for f in &bin {
                    let bytes = self
                        .store
                        .get(&ObjPath::from(f.path.clone()))
                        .await
                        .with_context(|| format!("reading {} for compaction", f.path))?
                        .bytes()
                        .await?;
                    encode::stream_parquet_into(bytes, &mut w)?;
                }
                let in_progress = w.in_progress_size();
                let (data, stats) = w.finish()?;
                // The output key includes a digest of the bytes, not just the
                // generation and bin sequence. Two concurrent compaction
                // attempts can observe the same generation and write the same
                // bin index; if their input sets differ, a generation-only key
                // would let the loser overwrite the file the winning manifest
                // references. Content-addressing makes each output immutable:
                // identical bytes reuse the same key (idempotent), different
                // bytes cannot collide.
                let digest = content_hash(&data);
                let path = format!(
                    "{}/{}/c{generation}-{seq:05}-{digest}.parquet",
                    self.table,
                    tier.as_str()
                );
                seq += 1;
                let len = data.len() as u64;
                self.store
                    .put(&ObjPath::from(path.clone()), data.into())
                    .await
                    .with_context(|| format!("writing compacted {path}"))?;

                tracing::debug!(
                    tier = tier.as_str(),
                    files = bin.len(),
                    out_bytes = len,
                    rows = stats.rows,
                    writer_in_progress_bytes = in_progress,
                    "compacted bin"
                );

                // Stats are recomputed from the merged rows by `MergeWriter`
                // (authoritative even if some input files predate value stats),
                // so the compacted file still prunes by service/level/trigram.
                new_files.push(file_from_stats(path, len, tier, stats));
                for f in &bin {
                    to_retire.push(f.path.clone());
                }
                after += 1;
                merged += bin.len();
                merged_this_pass += bin.len();
            }

            reports.push(CompactionReport {
                tier,
                files_before: before,
                files_after: after,
                files_merged: merged,
            });
        }

        Ok(PreparedCompaction {
            generation,
            original_files: manifest.files,
            new_files,
            to_retire,
            reports,
            more,
        })
    }

    /// Publish prepared outputs while serialized with local ingest sidecar writes.
    /// Returns None when a fresh preparation is required.
    pub async fn publish_compaction(
        &self,
        prepared: PreparedCompaction,
    ) -> anyhow::Result<Option<(Vec<CompactionReport>, bool)>> {
        let mut incoming = TrigramIndex::default();
        for f in &prepared.new_files {
            if let Some(t) = &f.message_trigrams {
                incoming.insert(f.path.clone(), t.clone());
            }
            if let Some(rgs) = &f.row_group_trigrams {
                incoming.insert_row_groups(f.path.clone(), rgs.clone());
            }
        }
        for _ in 0..MAX_COMMIT_RETRIES {
            let (mut manifest, base) = self.load_manifest_versioned().await?;
            if manifest.compaction_gen != prepared.generation
                || !manifest.files.starts_with(&prepared.original_files)
            {
                return Ok(None);
            }
            // Appends keep existing descriptors in order. Retain their suffix
            // and the current tombstones so a CAS retry can reuse the output.
            self.merge_trigrams(&incoming).await?;
            let appended = manifest.files.split_off(prepared.original_files.len());
            manifest.files.clone_from(&prepared.new_files);
            manifest.files.extend(appended);
            verdigris_core::minute::MinuteSummary::cap_manifest(&mut manifest.files);
            manifest.compaction_gen = prepared.generation + 1;
            manifest.retire(prepared.to_retire.iter().cloned(), self.clock.now_millis());
            #[cfg(test)]
            {
                let hook = self.before_compaction_commit.lock().unwrap().take();
                if let Some(hook) = hook {
                    hook().await;
                }
            }
            if self.commit_manifest(&manifest, base).await? == CommitOutcome::Committed {
                let _ = self.prune_trigrams(&manifest).await;
                return Ok(Some((prepared.reports, prepared.more)));
            }
        }
        anyhow::bail!("compaction commit failed after {MAX_COMMIT_RETRIES} retries")
    }
}

/// Immutable compaction outputs and the snapshot they were built from.
pub struct PreparedCompaction {
    generation: u64,
    original_files: Vec<DataFile>,
    new_files: Vec<DataFile>,
    to_retire: Vec<String>,
    reports: Vec<CompactionReport>,
    more: bool,
}

/// Per-tier outcome of a compaction run.
#[derive(Debug, Clone)]
pub struct CompactionReport {
    pub tier: Tier,
    pub files_before: usize,
    pub files_after: usize,
    pub files_merged: usize,
}

/// How many files a [`Ingestor::compact`] pass would merge *right now*, per tier,
/// for `target_bytes` — i.e. files that fall into a multi-file bin (a lone file
/// already at/over target is left untouched, so it isn't pending). Pure and
/// manifest-only: no data reads, no `DataFile` clones, so the auto-compaction
/// scheduler and `/v1/metrics` can call it on every tick cheaply.
///
/// This mirrors the binning in [`bin_by_bytes`] exactly (same greedy accumulation,
/// same trailing-remainder bin); the `pending_matches_compact` test pins the two
/// together so this count can never drift from what compaction actually merges.
pub fn pending_compaction(manifest: &Manifest, target_bytes: u64) -> Vec<(Tier, usize)> {
    let mut out = Vec::new();
    for tier in Tier::ALL {
        let mut pending = 0usize;
        let mut acc = 0u64;
        let mut bin_len = 0usize;
        for f in manifest.files.iter().filter(|f| f.tier == tier) {
            acc += f.bytes;
            bin_len += 1;
            if acc >= target_bytes {
                if bin_len > 1 {
                    pending += bin_len; // this closed bin is a real merge
                }
                acc = 0;
                bin_len = 0;
            }
        }
        if bin_len > 1 {
            pending += bin_len; // trailing remainder bin
        }
        if pending > 0 {
            out.push((tier, pending));
        }
    }
    out
}

/// Total files pending a merge across all tiers.
pub fn pending_compaction_total(manifest: &Manifest, target_bytes: u64) -> usize {
    pending_compaction(manifest, target_bytes)
        .iter()
        .map(|(_, n)| n)
        .sum()
}

/// Greedily group files (in order) into bins whose total size reaches
/// `target_bytes`. A trailing remainder forms its own bin.
fn bin_by_bytes(files: &[DataFile], target_bytes: u64) -> Vec<Vec<DataFile>> {
    let mut bins = Vec::new();
    let mut cur: Vec<DataFile> = Vec::new();
    let mut acc = 0u64;
    for f in files {
        cur.push(f.clone());
        acc += f.bytes;
        if acc >= target_bytes {
            bins.push(std::mem::take(&mut cur));
            acc = 0;
        }
    }
    if !cur.is_empty() {
        bins.push(cur);
    }
    bins
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    #[tokio::test]
    async fn ingest_routes_by_severity_and_writes_manifest() {
        use std::collections::HashSet;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let ing = Ingestor::new(store, "logs");
        let routing = RoutingConfig::default();

        let records = generate::generate(1000, 1, 0);
        let policy = BatchPolicy {
            max_rows: 250,
            max_bytes: usize::MAX,
        };
        ing.ingest(records, &routing, policy).await.unwrap();

        let manifest = ing.load_manifest().await.unwrap();
        assert_eq!(manifest.total_rows(), 1000);
        assert!(manifest.total_bytes() > 0);

        // Generated data has ERROR/WARN/INFO/DEBUG, so it routes to >1 tier,
        // and the file paths reflect the tier prefix.
        let tiers: HashSet<_> = manifest.files.iter().map(|f| f.tier).collect();
        assert!(tiers.len() >= 2, "expected multiple tiers, got {tiers:?}");
        assert!(manifest.files.iter().any(|f| f.path.contains("/hot/")));
        assert!(manifest
            .files
            .iter()
            .all(|f| f.path.contains(&format!("/{}/", f.tier.as_str()))));

        // A second ingest appends, continuing each tier's sequence.
        let more = generate::generate(100, 2, 10_000_000);
        ing.ingest(more, &routing, policy).await.unwrap();
        let manifest = ing.load_manifest().await.unwrap();
        assert_eq!(manifest.total_rows(), 1100);
    }

    #[tokio::test]
    async fn compaction_merges_small_files_without_data_loss() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let ing = Ingestor::new(store, "logs");
        let routing = RoutingConfig::default();
        let policy = BatchPolicy {
            max_rows: 100,
            max_bytes: usize::MAX,
        };

        // Many small ingests -> many small files (the streaming reality).
        for i in 0u64..10 {
            let recs = generate::generate(100, i, (i as i64) * 1_000_000);
            ing.ingest(recs, &routing, policy).await.unwrap();
        }
        let before = ing.load_manifest().await.unwrap();
        let rows_before = before.total_rows();
        assert!(before.files.len() > 3, "expected many small files");
        let span = |m: &Manifest| {
            (
                m.files.iter().map(|f| f.min_ts).min().unwrap(),
                m.files.iter().map(|f| f.max_ts).max().unwrap(),
            )
        };
        let span_before = span(&before);

        // Large target -> each tier collapses toward a single file.
        let reports = ing.compact(10 * 1024 * 1024).await.unwrap();
        assert!(!reports.is_empty());

        let after = ing.load_manifest().await.unwrap();
        assert!(
            after.files.len() < before.files.len(),
            "expected fewer files after compaction ({} -> {})",
            before.files.len(),
            after.files.len()
        );
        assert_eq!(after.total_rows(), rows_before, "no rows lost");
        assert_eq!(after.compaction_gen, 1);
        // The streaming merge recomputes min/max ts from the rows it writes rather
        // than inheriting them from the inputs' manifest entries; the time span it
        // reports must still cover exactly what went in, or the planner would prune
        // away real data.
        assert_eq!(
            span(&after),
            span_before,
            "time span changed across compaction"
        );
        // Compacted files use the new naming scheme.
        assert!(after.files.iter().any(|f| f.path.contains("/c0-")));
    }

    #[tokio::test]
    async fn compaction_retires_old_files_until_the_grace_period_ends() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let clock = Arc::new(verdigris_core::clock::SimClock::new(1_000_000));
        let ing = Ingestor::new(store.clone(), "logs")
            .with_clock(clock.clone())
            .with_retired_grace_ms(60_000);
        let routing = RoutingConfig::default();
        let policy = BatchPolicy {
            max_rows: 100,
            max_bytes: usize::MAX,
        };
        for i in 0u64..10 {
            let recs = generate::generate(100, i, (i as i64) * 1_000_000);
            ing.ingest(recs, &routing, policy).await.unwrap();
        }

        // A reader snapshot taken before compaction — the exact files an
        // in-flight query would hold.
        let old = ing.load_manifest().await.unwrap();
        let old_paths: Vec<String> = old.files.iter().map(|f| f.path.clone()).collect();
        assert!(old_paths.len() > 3);

        let reports = ing.compact(10 * 1024 * 1024).await.unwrap();
        assert!(!reports.is_empty());

        let after = ing.load_manifest().await.unwrap();
        assert!(
            after.files.len() < old_paths.len(),
            "compaction should reduce the live file count"
        );
        // Every source path is a tombstone, and every object is still readable:
        // the query that loaded `old` can finish instead of hitting NotFound.
        assert_eq!(after.retired.len(), old_paths.len());
        for p in &old_paths {
            assert!(
                store.get(&ObjPath::from(p.clone())).await.is_ok(),
                "retired object {p} must survive the commit"
            );
        }
        // Compaction output keys carry a content digest, so two attempts that
        // observed the same generation can never share a writable key.
        for f in &after.files {
            let name = f.path.rsplit('/').next().unwrap();
            assert!(name.starts_with("c0-"), "generation in key: {name}");
            let parts: Vec<&str> = name.trim_end_matches(".parquet").split('-').collect();
            assert_eq!(parts.len(), 3, "c<gen>-<seq>-<digest>: {name}");
            assert_eq!(parts[2].len(), 16, "16-hex content digest: {name}");
        }
        // Nothing is reclaimed inside the grace window.
        assert_eq!(ing.reclaim_retired(60_000).await.unwrap(), 0);
        assert!(!ing.load_manifest().await.unwrap().retired.is_empty());

        // After the grace period it is safe to delete them.
        clock.advance(60_000);
        let deleted = ing.reclaim_retired(60_000).await.unwrap();
        assert_eq!(deleted, old_paths.len());
        let reclaimed = ing.load_manifest().await.unwrap();
        assert!(reclaimed.retired.is_empty(), "tombstones drained");
        for p in &old_paths {
            assert!(
                store.get(&ObjPath::from(p.clone())).await.is_err(),
                "reclaimed object {p} should be gone"
            );
        }
        // Live compacted files are untouched.
        for f in &reclaimed.files {
            assert!(store.get(&ObjPath::from(f.path.clone())).await.is_ok());
        }
    }

    #[test]
    fn pending_compaction_counts_only_multi_file_bins() {
        // Hot: three 100-byte files, target 250 -> bin [a,b] closes at 200<250? no,
        // 100+100=200 < 250, +c=300 >=250 -> one bin of 3 -> all 3 pending.
        let mut m = Manifest::new("logs");
        for p in ["logs/hot/a", "logs/hot/b", "logs/hot/c"] {
            m.add(sample_file(p));
        }
        assert_eq!(pending_compaction_total(&m, 250), 3);

        // One file already over target -> its own bin, nothing pending.
        let mut m2 = Manifest::new("logs");
        let mut big = sample_file("logs/hot/big");
        big.bytes = 1000;
        m2.add(big);
        assert_eq!(pending_compaction_total(&m2, 250), 0);
    }

    #[tokio::test]
    async fn pending_matches_compact() {
        // The invariant: pending_compaction_total (a manifest-only estimate) must
        // equal the files compact() actually merges (sum of files_merged). If the
        // binning ever drifts, this fails.
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let ing = Ingestor::new(store, "logs");
        let routing = RoutingConfig::default();
        let policy = BatchPolicy {
            max_rows: 100,
            max_bytes: usize::MAX,
        };
        for i in 0u64..10 {
            let recs = generate::generate(100, i, (i as i64) * 1_000_000);
            ing.ingest(recs, &routing, policy).await.unwrap();
        }
        let target = 10 * 1024 * 1024;
        let m = ing.load_manifest().await.unwrap();
        let predicted = pending_compaction_total(&m, target);

        let reports = ing.compact(target).await.unwrap();
        let merged: usize = reports.iter().map(|r| r.files_merged).sum();
        assert_eq!(
            predicted, merged,
            "pending estimate must equal files actually merged"
        );
    }

    #[tokio::test]
    async fn prepared_compaction_preserves_appends_and_rejects_stale_publish() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let ing = Ingestor::new(store, "logs");
        let routing = RoutingConfig::default();
        let policy = BatchPolicy {
            max_rows: 100,
            max_bytes: usize::MAX,
        };
        let target = 10 * 1024 * 1024;
        for i in 0u64..4 {
            ing.ingest(
                generate::generate(100, i, i as i64 * 1_000_000),
                &routing,
                policy,
            )
            .await
            .unwrap();
        }
        let prepared = ing.prepare_compaction(target, usize::MAX).await.unwrap();
        assert!(!prepared.to_retire.is_empty());
        let stale = ing.prepare_compaction(target, usize::MAX).await.unwrap();
        let appended = ing
            .ingest(generate::generate(100, 4, 4_000_000), &routing, policy)
            .await
            .unwrap();
        assert!(!appended.is_empty());
        let appended_manifest = ing.load_manifest().await.unwrap();
        let appended_files = &appended_manifest.files[prepared.original_files.len()..];
        assert_eq!(appended_files.len(), appended.len());
        let retired = prepared.to_retire.clone();
        assert!(ing.publish_compaction(prepared).await.unwrap().is_some());
        let committed = ing.load_manifest().await.unwrap();
        assert!(committed.files.ends_with(appended_files));
        assert_eq!(committed.files.iter().map(|f| f.rows).sum::<u64>(), 500);
        assert!(retired
            .iter()
            .all(|path| committed.retired.iter().any(|f| f.path == *path)));
        assert!(ing.publish_compaction(stale).await.unwrap().is_none());
        let after = ing.load_manifest().await.unwrap();
        assert_eq!(after.compaction_gen, committed.compaction_gen);
        assert_eq!(after.files, committed.files);
    }

    #[tokio::test]
    async fn prepared_compaction_retries_after_manifest_etag_conflict() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let ing = Ingestor::new(store.clone(), "logs");
        let routing = RoutingConfig::default();
        let policy = BatchPolicy {
            max_rows: 100,
            max_bytes: usize::MAX,
        };
        for i in 0u64..4 {
            ing.ingest(
                generate::generate(100, i, i as i64 * 1_000_000),
                &routing,
                policy,
            )
            .await
            .unwrap();
        }

        let (before, _) = ing.load_manifest_versioned().await.unwrap();
        let target = 10 * 1024 * 1024;
        let discarded = ing.prepare_compaction(target, usize::MAX).await.unwrap();
        assert!(!discarded.to_retire.is_empty());
        drop(discarded);
        let (after_drop, _) = ing.load_manifest_versioned().await.unwrap();
        assert_eq!(
            serde_json::to_vec(&after_drop).unwrap(),
            serde_json::to_vec(&before).unwrap()
        );

        let prepared = ing.prepare_compaction(target, usize::MAX).await.unwrap();
        let new_files = prepared.new_files.clone();
        let to_retire = prepared.to_retire.clone();
        let writer = Ingestor::new(store, "logs");
        let appended = writer
            .write_batches(generate::generate(100, 4, 4_000_000), &routing, policy)
            .await
            .unwrap();
        assert!(!appended.is_empty());
        let concurrent_files = appended.clone();
        let tombstone = "logs/hot/concurrently-retired.parquet";

        // Commit over the ETag that publish has already read. Its first PUT
        // must conflict before the next attempt can preserve this suffix.
        *ing.before_compaction_commit.lock().unwrap() = Some(Box::new(move || {
            Box::pin(async move {
                let (mut manifest, base) = writer.load_manifest_versioned().await.unwrap();
                for file in concurrent_files {
                    manifest.add(file);
                }
                manifest.retire([tombstone.to_owned()], writer.clock.now_millis());
                assert_eq!(
                    writer.commit_manifest(&manifest, base).await.unwrap(),
                    CommitOutcome::Committed
                );
            })
        }));
        assert!(ing.publish_compaction(prepared).await.unwrap().is_some());
        let after = ing.load_manifest().await.unwrap();
        assert_eq!(after.compaction_gen, before.compaction_gen + 1);
        assert!(after
            .files
            .iter()
            .map(|file| &file.path)
            .eq(new_files.iter().chain(&appended).map(|file| &file.path)));
        assert_eq!(after.files.iter().map(|f| f.rows).sum::<u64>(), 500);
        assert!(to_retire
            .iter()
            .all(|path| after.retired.iter().any(|file| file.path == *path)));
        assert!(after.retired.iter().any(|file| file.path == tombstone));
    }

    #[tokio::test]
    async fn bounded_compaction_drains_and_matches_unbounded() {
        // Invariant: draining a backlog with small bounded passes ends in the same
        // file layout as one unbounded pass — just spread over multiple commits so
        // no single pass holds the ingest lock for long.
        let routing = RoutingConfig::default();
        let policy = BatchPolicy {
            max_rows: 100,
            max_bytes: usize::MAX,
        };
        let target = 10 * 1024 * 1024;

        let a = Ingestor::new(Arc::new(InMemory::new()) as Arc<dyn ObjectStore>, "logs");
        let b = Ingestor::new(Arc::new(InMemory::new()) as Arc<dyn ObjectStore>, "logs");
        // Identical data into both (generator is deterministic).
        for i in 0u64..20 {
            a.ingest(
                generate::generate(100, i, (i as i64) * 1_000_000),
                &routing,
                policy,
            )
            .await
            .unwrap();
            b.ingest(
                generate::generate(100, i, (i as i64) * 1_000_000),
                &routing,
                policy,
            )
            .await
            .unwrap();
        }
        let before = a.load_manifest().await.unwrap().files.len();
        assert!(before > 6, "expected a backlog, got {before}");

        // A: one unbounded pass leaves nothing pending.
        let (_ra, more_a) = a.compact_bounded(target, usize::MAX).await.unwrap();
        assert!(!more_a);

        // B: tiny budget -> many bounded passes until drained.
        let mut passes = 0usize;
        loop {
            let (_rb, more) = b.compact_bounded(target, 4).await.unwrap();
            passes += 1;
            assert!(passes < 1000, "must terminate");
            if !more {
                break;
            }
        }
        assert!(
            passes > 1,
            "small budget should need multiple passes, took {passes}"
        );

        let fa = a.load_manifest().await.unwrap();
        let fb = b.load_manifest().await.unwrap();
        assert_eq!(fa.total_rows(), fb.total_rows(), "no rows lost either way");
        assert_eq!(
            fa.files.len(),
            fb.files.len(),
            "bounded drains to the same layout"
        );
        assert_eq!(pending_compaction_total(&fb, target), 0, "fully drained");
    }

    fn sample_file(path: &str) -> DataFile {
        DataFile {
            path: path.into(),
            bytes: 100,
            rows: 10,
            min_ts: 0,
            max_ts: 100,
            tier: Tier::Hot,
            services: vec![],
            levels: vec![],
            minute_summary: None,
            message_trigrams: None,
            row_groups: 0,
            row_group_trigrams: None,
        }
    }

    #[tokio::test]
    async fn ingested_files_carry_value_stats_that_prune_scans() {
        use verdigris_core::batch::LogRecord;
        use verdigris_core::estimate::select_files;
        use verdigris_core::manifest::Predicate;
        use verdigris_core::model::{Level, Tier};

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let ing = Ingestor::new(store, "logs");
        let routing = RoutingConfig::default();
        let policy = BatchPolicy {
            max_rows: 1000,
            max_bytes: usize::MAX,
        };

        let rec = |svc: &str| LogRecord {
            ts_millis: 1,
            level: Level::Error, // all ERROR → same (hot) tier, so only service separates files
            service: svc.into(),
            status: Some(500),
            message: "boom".into(),
            trace_id: None,
            attrs: Default::default(),
        };
        // Two separate ingests → two separate hot files, one per service.
        ing.ingest(vec![rec("auth"), rec("auth")], &routing, policy)
            .await
            .unwrap();
        ing.ingest(vec![rec("billing")], &routing, policy)
            .await
            .unwrap();

        let m = ing.load_manifest().await.unwrap();
        assert_eq!(m.files.len(), 2, "expected one file per ingest");
        assert!(m.files.iter().all(|f| f.tier == Tier::Hot));
        // Stats were recorded from the real rows.
        assert!(m
            .files
            .iter()
            .any(|f| f.services == vec!["auth".to_string()]));
        assert!(m
            .files
            .iter()
            .any(|f| f.services == vec!["billing".to_string()]));
        assert!(m
            .files
            .iter()
            .all(|f| f.levels == vec!["ERROR".to_string()]));

        // `service:auth` prunes the billing file at plan time; `service:search`
        // (present in neither) prunes both.
        let auth = select_files(&m, &[Tier::Hot], None, &[Predicate::service("auth")]);
        assert_eq!(auth.len(), 1);
        assert_eq!(auth[0].services, vec!["auth".to_string()]);
        let none = select_files(&m, &[Tier::Hot], None, &[Predicate::service("search")]);
        assert!(none.is_empty(), "a value in no file scans nothing");
        // No predicate → both files.
        assert_eq!(select_files(&m, &[Tier::Hot], None, &[]).len(), 2);
    }

    #[tokio::test]
    async fn compaction_recomputes_value_stats_from_merged_rows() {
        use verdigris_core::batch::LogRecord;
        use verdigris_core::estimate::select_files;
        use verdigris_core::manifest::Predicate;
        use verdigris_core::model::{Level, Tier};

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let ing = Ingestor::new(store, "logs");
        let routing = RoutingConfig::default();
        let policy = BatchPolicy {
            max_rows: 1,
            max_bytes: usize::MAX,
        };

        let rec = |svc: &str| LogRecord {
            ts_millis: 1,
            level: Level::Error,
            service: svc.into(),
            status: Some(500),
            message: "x".into(),
            trace_id: None,
            attrs: Default::default(),
        };
        // Many tiny single-row hot files across two services.
        for svc in ["auth", "auth", "billing", "auth"] {
            ing.ingest(vec![rec(svc)], &routing, policy).await.unwrap();
        }
        ing.compact(10 * 1024 * 1024).await.unwrap();

        let m = ing.load_manifest().await.unwrap();
        // Merged into one file whose stats are the UNION recomputed from the rows.
        let hot: Vec<_> = m.files.iter().filter(|f| f.tier == Tier::Hot).collect();
        assert_eq!(hot.len(), 1, "one compacted hot file");
        assert_eq!(
            hot[0].services,
            vec!["auth".to_string(), "billing".to_string()]
        );
        // Both services still prune correctly against the compacted file.
        assert_eq!(
            select_files(&m, &[Tier::Hot], None, &[Predicate::service("auth")]).len(),
            1
        );
        assert_eq!(
            select_files(&m, &[Tier::Hot], None, &[Predicate::service("billing")]).len(),
            1
        );
        assert!(select_files(&m, &[Tier::Hot], None, &[Predicate::service("gateway")]).is_empty());
    }

    #[tokio::test]
    async fn free_text_prunes_files_and_survives_compaction() {
        use verdigris_core::batch::LogRecord;
        use verdigris_core::estimate::select_files;
        use verdigris_core::manifest::Predicate;
        use verdigris_core::model::{Level, Tier};

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let ing = Ingestor::new(store, "logs");
        let routing = RoutingConfig::default();
        let policy = BatchPolicy {
            max_rows: 1000,
            max_bytes: usize::MAX,
        };

        let rec = |msg: &str| LogRecord {
            ts_millis: 1,
            level: Level::Error,
            service: "auth".into(),
            status: Some(500),
            message: msg.into(),
            trace_id: None,
            attrs: Default::default(),
        };
        // Two separate hot files with distinct message vocabularies.
        ing.ingest(
            vec![rec("connection timeout to db-primary")],
            &routing,
            policy,
        )
        .await
        .unwrap();
        ing.ingest(
            vec![rec("NullPointerException at AuthFilter.java:42")],
            &routing,
            policy,
        )
        .await
        .unwrap();

        // The lean path: a manifest load carries no trigram payload at all.
        // This is the point of the sidecar — a non-text query never pays for it.
        let lean = ing.load_manifest().await.unwrap();
        assert_eq!(lean.files.len(), 2);
        assert!(
            lean.files.iter().all(|f| f.message_trigrams.is_none()),
            "load_manifest must not carry trigrams; they belong in the sidecar"
        );
        // ...and without them, a text predicate prunes nothing. Conservative, not
        // wrong: every file survives, so no real match can be dropped.
        assert_eq!(
            select_files(
                &lean,
                &[Tier::Hot],
                None,
                &[Predicate::message_contains("timeout")]
            )
            .len(),
            2,
            "unhydrated trigrams must not prune"
        );

        // The text path: hydrate from the sidecar, then prune as before.
        let m = ing.load_manifest_with_trigrams().await.unwrap();
        assert_eq!(m.files.len(), 2);
        assert!(m.files.iter().all(|f| f.message_trigrams.is_some()));

        // A term unique to one file scans only that file — including an in-word
        // substring, matching `ILIKE '%…%'` semantics ("ointer" ⊂ "NullPointer").
        assert_eq!(
            select_files(
                &m,
                &[Tier::Hot],
                None,
                &[Predicate::message_contains("timeout")]
            )
            .len(),
            1
        );
        assert_eq!(
            select_files(
                &m,
                &[Tier::Hot],
                None,
                &[Predicate::message_contains("ointer")]
            )
            .len(),
            1
        );
        // A term in no file scans nothing; a short term can't prune anything.
        assert!(select_files(
            &m,
            &[Tier::Hot],
            None,
            &[Predicate::message_contains("kubelet")]
        )
        .is_empty());
        assert_eq!(
            select_files(&m, &[Tier::Hot], None, &[Predicate::message_contains("db")]).len(),
            2
        );

        // Compaction merges both files and recomputes the trigram set from the
        // merged rows — both vocabularies still match, absent terms still prune.
        ing.compact(10 * 1024 * 1024).await.unwrap();
        let m = ing.load_manifest_with_trigrams().await.unwrap();
        assert_eq!(m.files.len(), 1, "one compacted hot file");
        for term in ["timeout", "ointer"] {
            assert_eq!(
                select_files(&m, &[Tier::Hot], None, &[Predicate::message_contains(term)]).len(),
                1,
                "term {term:?} must survive compaction"
            );
        }
        assert!(select_files(
            &m,
            &[Tier::Hot],
            None,
            &[Predicate::message_contains("kubelet")]
        )
        .is_empty());
        // The recorded stat round-trips the sidecar JSON (base64 bitmap).
        let t = m.files[0].message_trigrams.as_ref().unwrap();
        assert_eq!(t.contains_term("db-primary"), Some(true));

        // Compaction retires the pre-merge paths. The sidecar keeps only live
        // entries, so it does not grow without bound as files are rewritten.
        let idx = ing.load_trigrams().await.unwrap();
        assert_eq!(
            idx.len(),
            1,
            "sidecar should hold exactly the live compacted file"
        );
    }

    /// `load_manifest_for` is the one place that decides whether to pay for the
    /// sidecar, so it gets its own test: text predicates hydrate, everything
    /// else stays lean.
    #[tokio::test]
    async fn load_manifest_for_fetches_trigrams_only_when_text_can_use_them() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let ing = Ingestor::new(store, "logs");
        let routing = RoutingConfig::default();
        let policy = BatchPolicy::default();
        ing.ingest(
            vec![LogRecord {
                ts_millis: 1,
                level: verdigris_core::model::Level::Error,
                service: "auth".into(),
                status: Some(500),
                message: "connection timeout to db-primary".into(),
                trace_id: None,
                attrs: Default::default(),
            }],
            &routing,
            policy,
        )
        .await
        .unwrap();

        // No predicates at all, and non-text predicates: stay lean.
        for preds in [vec![], vec![Predicate::service("auth")]] {
            let m = ing.load_manifest_for(&preds).await.unwrap();
            assert!(
                m.files.iter().all(|f| f.message_trigrams.is_none()),
                "non-text query must not fetch the trigram sidecar"
            );
        }

        // A text predicate: hydrate.
        let m = ing
            .load_manifest_for(&[Predicate::message_contains("timeout")])
            .await
            .unwrap();
        assert!(
            m.files.iter().all(|f| f.message_trigrams.is_some()),
            "text query must hydrate trigrams"
        );

        // Mixed: one text predicate is enough.
        let m = ing
            .load_manifest_for(&[
                Predicate::service("auth"),
                Predicate::message_contains("timeout"),
            ])
            .await
            .unwrap();
        assert!(m.files.iter().all(|f| f.message_trigrams.is_some()));
    }

    #[tokio::test]
    async fn optimistic_commit_rejects_a_stale_writer() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let ing = Ingestor::new(store, "logs");

        // Create the manifest (no base version yet).
        let mut m0 = Manifest::new("logs");
        m0.add(sample_file("logs/hot/part-a.parquet"));
        assert_eq!(
            ing.commit_manifest(&m0, None).await.unwrap(),
            CommitOutcome::Committed
        );

        // Two writers load the SAME current version.
        let (mut w1, v1) = ing.load_manifest_versioned().await.unwrap();
        let (mut w2, v2) = ing.load_manifest_versioned().await.unwrap();
        assert!(v1.is_some(), "an existing manifest must carry a version");

        // Writer 1 commits first — succeeds and bumps the stored version.
        w1.add(sample_file("logs/hot/part-b.parquet"));
        assert_eq!(
            ing.commit_manifest(&w1, v1).await.unwrap(),
            CommitOutcome::Committed
        );

        // Writer 2's base version is now stale — rejected, not silently clobbering.
        w2.add(sample_file("logs/hot/part-c.parquet"));
        assert_eq!(
            ing.commit_manifest(&w2, v2).await.unwrap(),
            CommitOutcome::Conflict
        );

        // The winner survived; the loser did not overwrite it.
        let m = ing.load_manifest().await.unwrap();
        let paths: HashSet<_> = m.files.iter().map(|f| f.path.as_str()).collect();
        assert!(paths.contains("logs/hot/part-b.parquet"));
        assert!(!paths.contains("logs/hot/part-c.parquet"));
    }

    #[tokio::test]
    async fn failed_delete_keeps_a_durable_tombstone_for_restart() {
        use verdigris_core::rng::{Rng, SeededRng};
        use verdigris_storage::SimObjectStore;
        let clock = Arc::new(SimClock::new(1_000));
        let store = Arc::new(SimObjectStore::new(clock.clone()));
        let path = ObjPath::from("logs/hot/retired.parquet");
        let bytes = bytes::Bytes::from_static(b"retired bytes");
        store.put(&path, bytes.clone().into()).await.unwrap();
        let writer = Ingestor::new(store.clone(), "logs").with_clock(clock.clone());
        let mut manifest = Manifest::new("logs");
        manifest.retire([path.to_string()], 1_000);
        assert_eq!(
            writer.commit_manifest(&manifest, None).await.unwrap(),
            CommitOutcome::Committed
        );
        drop(writer);
        clock.advance(5_000);
        // Pick a reproducible seed for a successful manifest GET followed by a
        // failed DELETE. This exercises the error branch on the real store seam.
        const PPM: u32 = 500_000;
        let seed = (0..128)
            .find(|seed| {
                let mut rng = SeededRng::from_seed(*seed);
                rng.next_u64() % 1_000_000 >= u64::from(PPM)
                    && rng.next_u64() % 1_000_000 < u64::from(PPM)
            })
            .unwrap();
        let store = Arc::new(
            Arc::try_unwrap(store)
                .unwrap()
                .with_seed(seed)
                .with_fault_rate_ppm(PPM),
        );
        let first = Ingestor::new(store.clone(), "logs").with_clock(clock.clone());
        assert_eq!(
            first.reclaim_retired(1_000).await.unwrap(),
            0,
            "seed {seed}"
        );
        drop(first);
        let store = Arc::new(Arc::try_unwrap(store).unwrap().with_fault_rate_ppm(0));
        let restarted = Ingestor::new(store.clone(), "logs").with_clock(clock);
        assert_eq!(
            store.get(&path).await.unwrap().bytes().await.unwrap(),
            bytes
        );
        assert_eq!(restarted.load_manifest().await.unwrap().retired.len(), 1);
        assert_eq!(restarted.reclaim_retired(1_000).await.unwrap(), 1);
        assert!(matches!(
            store.head(&path).await,
            Err(object_store::Error::NotFound { .. })
        ));
        assert!(restarted.load_manifest().await.unwrap().retired.is_empty());
        assert_eq!(restarted.reclaim_retired(1_000).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn repair_legacy_live_tombstone_without_deleting_bytes() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let ing = Ingestor::new(store.clone(), "logs");
        let file = sample_file("logs/hot/part-00001.parquet");
        let path = ObjPath::from(file.path.as_str());
        store
            .put(&path, bytes::Bytes::from_static(b"legacy bytes").into())
            .await
            .unwrap();
        let mut old = Manifest::new("logs");
        old.retire([file.path.clone()], 0);
        old.add(file);
        assert_eq!(
            ing.commit_manifest(&old, None).await.unwrap(),
            CommitOutcome::Committed
        );
        assert_eq!(ing.reclaim_retired(0).await.unwrap(), 0);
        let current = ing.load_manifest().await.unwrap();
        assert!(current.retired.is_empty());
        assert_eq!(current.files.len(), 1);
        assert_eq!(
            store
                .get(&path)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            b"legacy bytes"
        );
    }

    #[tokio::test]
    async fn append_dedupes_duplicate_paths() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let ing = Ingestor::new(store, "logs");
        let f = ing
            .write_batches(
                generate::generate(1, 42, 0),
                &RoutingConfig::default(),
                BatchPolicy::default(),
            )
            .await
            .unwrap()
            .pop()
            .unwrap();
        ing.append_files(std::slice::from_ref(&f)).await.unwrap();
        // Re-appending the same path (retry / content-hash duplicate) must not
        // double-count.
        ing.append_files(std::slice::from_ref(&f)).await.unwrap();
        let m = ing.load_manifest().await.unwrap();
        assert_eq!(m.files.iter().filter(|x| x.path == f.path).count(), 1);
    }

    #[tokio::test]
    async fn concurrent_ingests_preserve_all_rows() {
        // Two writers sharing one table+store, committing concurrently. With the
        // old blind put they would collide on file paths and clobber each other's
        // manifest; with content-addressed files + optimistic commits, every row
        // survives.
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let routing = RoutingConfig::default();
        let policy = BatchPolicy {
            max_rows: 40,
            max_bytes: usize::MAX,
        };
        let a = Ingestor::new(store.clone(), "logs");
        let b = Ingestor::new(store.clone(), "logs");
        // Different seeds+offsets → different content → different file hashes.
        let ra = generate::generate(200, 1, 0);
        let rb = generate::generate(200, 2, 9_000_000);
        let (xa, xb) = tokio::join!(
            a.ingest(ra, &routing, policy),
            b.ingest(rb, &routing, policy)
        );
        xa.unwrap();
        xb.unwrap();
        let m = a.load_manifest().await.unwrap();
        assert_eq!(
            m.total_rows(),
            400,
            "both writers' rows must survive the concurrent commit"
        );
    }
}
