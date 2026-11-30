//! The S3 CAS lane (issue #9): the manifest commit against a store that can
//! actually reject a stale write.
//!
//! Every other test in this crate runs against `LocalFileSystem` or `InMemory`.
//! Neither is S3: the manifest commit is an optimistic compare-and-swap
//! (`PutMode::Create` for a new table, `PutMode::Update(etag)` after that), and
//! the property that makes it worth having is that the *store* answers with a
//! precondition failure instead of overwriting. Only a real S3 implementation
//! can demonstrate that, so these tests talk to an S3-compatible store —
//! Frostbyte locally, MinIO in the original CI lane — both of which implement
//! the same `If-Match` / `If-None-Match` contract.
//!
//! `#[ignore]`d on purpose, and gated on `VERDIGRIS_S3_ENDPOINT` (the
//! `VERDIGRIS_MINIO_*` names are still accepted): the lane needs a live service
//! and a request sequence that must not run on a developer machine or in
//! `cargo test --workspace`. A run without a service to talk to fails rather
//! than passes — an unrun check is not a passed check.

use std::collections::HashSet;

use bytes::Bytes;
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, UpdateVersion};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use verdigris_core::batch::{BatchPolicy, LogRecord};
use verdigris_core::config::{RoutingConfig, StorageConfig};
use verdigris_core::manifest::DataFile;
use verdigris_core::model::Level;
use verdigris_ingest::Ingestor;
use verdigris_storage::Store;

/// The premise of the ignored tests, pinned where it can run everywhere: the S3
/// backend has conditional put on unless told otherwise, so `build()`'s S3 arm
/// gets real CAS with no extra configuration.
///
/// It is worth a test of its own because the failure mode is silent: with
/// conditional put disabled, `AmazonS3::put_opts` returns `NotImplemented`, and
/// `commit_manifest` reads that as "backend cannot do CAS" and falls back to a
/// plain put — last-write-wins, exactly the lost update the CAS exists to stop.
#[test]
fn s3_backend_enables_conditional_put_by_default() {
    assert!(matches!(
        object_store::aws::S3ConditionalPut::default(),
        object_store::aws::S3ConditionalPut::ETagMatch
    ));
}

/// Read the first set variable from `keys`, so the Frostbyte lane and the
/// original MinIO CI lane can share one test.
fn env_or_any(keys: &[&str], default: &str) -> String {
    for key in keys {
        if let Ok(v) = std::env::var(key) {
            return v;
        }
    }
    default.to_string()
}

/// The production S3 arm of `build()`, not a hand-rolled `AmazonS3Builder`: if
/// the shipped config path stops producing a store with working conditional put,
/// this lane has to see it. The endpoint is the gate — without it these tests
/// panic rather than quietly pass.
fn s3_store() -> Store {
    let endpoint = env_or_any(&["VERDIGRIS_S3_ENDPOINT", "VERDIGRIS_MINIO_ENDPOINT"], "");
    assert!(
        !endpoint.is_empty(),
        "VERDIGRIS_S3_ENDPOINT is not set: this lane needs a live S3-compatible \
         service (Frostbyte locally, MinIO in the original CI lane) and must not \
         pass without one"
    );
    let cfg = StorageConfig::S3 {
        bucket: env_or_any(
            &["VERDIGRIS_S3_BUCKET", "VERDIGRIS_MINIO_BUCKET"],
            "verdigris-test",
        ),
        region: Some(env_or_any(
            &["VERDIGRIS_S3_REGION", "VERDIGRIS_MINIO_REGION"],
            "us-east-1",
        )),
        endpoint: Some(endpoint),
        allow_http: true,
        access_key_id: Some(env_or_any(
            &["VERDIGRIS_S3_ACCESS_KEY", "VERDIGRIS_MINIO_ACCESS_KEY"],
            "minioadmin",
        )),
        secret_access_key: Some(env_or_any(
            &["VERDIGRIS_S3_SECRET_KEY", "VERDIGRIS_MINIO_SECRET_KEY"],
            "minioadmin",
        )),
        prefix: None,
    };
    verdigris_storage::build(&cfg).expect("building the S3 store from config")
}

fn put_opts(mode: PutMode) -> PutOptions {
    PutOptions {
        mode,
        ..Default::default()
    }
}

fn manifest_path(table: &str) -> ObjPath {
    ObjPath::from(format!("{table}/_metadata/manifest.json"))
}

/// Drop the table's metadata so a rerun starts from the same state as the first
/// run. Data files are content-addressed and therefore identical across runs;
/// only the manifest and its sidecar carry history.
async fn reset(store: &Store, table: &str) {
    for path in [
        manifest_path(table),
        ObjPath::from(format!("{table}/_metadata/trigrams.json")),
    ] {
        match store.delete(&path).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(e) => panic!("clearing {path}: {e}"),
        }
    }
}

fn records(service: &str, n: usize) -> Vec<LogRecord> {
    (0..n)
        .map(|i| LogRecord {
            ts_millis: 1_700_000_000_000 + i as i64,
            level: Level::Info,
            service: service.to_string(),
            status: Some(200),
            // Distinct per record, so batches never collide on content hash and
            // these tests measure real appends rather than idempotent dedup.
            message: format!("{service} event {i}"),
            trace_id: Some(format!("trace-{service}-{i}")),
            attrs: Default::default(),
        })
        .collect()
}

fn update(e_tag: &str) -> PutMode {
    PutMode::Update(UpdateVersion {
        e_tag: Some(e_tag.to_string()),
        version: None,
    })
}

/// The contract the commit path assumes, verified against MinIO directly: a
/// create must not clobber, a stale update must be rejected *as a failed
/// precondition*, and an update at the current version must win.
///
/// This is the issue's "verify MinIO's semantics match what `object_store`
/// expects" item. Assertions are on the error variant, because a test that
/// accepts any error proves nothing about CAS.
#[tokio::test]
#[ignore = "needs a live S3 endpoint (Frostbyte or MinIO): CI-only lane"]
async fn conditional_put_contract() {
    let store = s3_store();
    let path = ObjPath::from("issue-9/conditional-put.json");
    let _ = store.delete(&path).await;

    store
        .put_opts(
            &path,
            Bytes::from_static(b"v1").into(),
            put_opts(PutMode::Create),
        )
        .await
        .expect("Create on a path that must not exist");

    // A second Create must be refused, not applied. `object_store`'s S3 arm maps
    // MinIO's 412 on If-None-Match:* to AlreadyExists (aws/mod.rs:188-200); some
    // S3-compatible stores report Precondition instead, and either is a refusal.
    let err = store
        .put_opts(
            &path,
            Bytes::from_static(b"clobber").into(),
            put_opts(PutMode::Create),
        )
        .await
        .expect_err("Create over an existing object must be rejected");
    assert!(
        matches!(
            err,
            object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. }
        ),
        "Create over an existing object: expected AlreadyExists or Precondition, got {err:?}"
    );

    let got = store.get(&path).await.expect("reading back v1");
    let v1 = got
        .meta
        .e_tag
        .clone()
        .expect("S3 must return an ETag: PutMode::Update requires one");
    assert_eq!(
        got.bytes().await.expect("v1 bytes").as_ref(),
        b"v1",
        "the rejected Create wrote anyway"
    );

    // Bodies differ on every write on purpose: an S3 single-part ETag is the
    // content's MD5, so rewriting identical bytes would leave the version
    // unchanged and make the next CAS assertion vacuous.
    let v2 = store
        .put_opts(
            &path,
            Bytes::from_static(b"v2").into(),
            put_opts(update(&v1)),
        )
        .await
        .expect("Update at the current version")
        .e_tag
        .expect("the update must return the new ETag");

    let err = store
        .put_opts(
            &path,
            Bytes::from_static(b"stale write").into(),
            put_opts(update(&v1)),
        )
        .await
        .expect_err("Update against a superseded ETag must be rejected");
    assert!(
        matches!(err, object_store::Error::Precondition { .. }),
        "stale Update: expected Precondition, got {err:?}"
    );
    assert_eq!(
        store
            .get(&path)
            .await
            .expect("reading back after the rejected update")
            .bytes()
            .await
            .expect("bytes")
            .as_ref(),
        b"v2",
        "the stale Update clobbered the winning write"
    );

    store
        .put_opts(
            &path,
            Bytes::from_static(b"v4").into(),
            put_opts(update(&v2)),
        )
        .await
        .expect("Update at the version the previous write returned");
    assert_eq!(
        store
            .get(&path)
            .await
            .expect("reading back v4")
            .bytes()
            .await
            .expect("bytes")
            .as_ref(),
        b"v4"
    );

    // `load_manifest_versioned` treats a missing manifest as "create a new
    // table"; that branch depends on NotFound arriving as its own variant.
    let err = store
        .get(&ObjPath::from("issue-9/definitely-absent.json"))
        .await
        .expect_err("a missing object must not read as empty");
    assert!(
        matches!(err, object_store::Error::NotFound { .. }),
        "missing object: expected NotFound, got {err:?}"
    );
}

/// Two writers append to one table at the same time. Both must land, and the
/// manifest must list each file exactly once.
///
/// The commit is *this* close to atomic — the base version is read and used with
/// no await in between — so whether a given run actually loses the race and
/// takes the `Precondition` path depends on MinIO's response ordering, and is not
/// observable from outside the `Ingestor`. The precondition contract itself is
/// pinned deterministically above; what this test adds is that the retry loop
/// converges on the real backend instead of losing a writer's files.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a live S3 endpoint (Frostbyte or MinIO): CI-only lane"]
async fn concurrent_commits_keep_both_writers_files() {
    const TABLE: &str = "issue-9/two-writers";
    const PER_WRITER: usize = 200;

    let store = s3_store();
    reset(&store, TABLE).await;
    let routing = RoutingConfig::default();
    let policy = BatchPolicy {
        max_rows: 40,
        max_bytes: usize::MAX,
    };

    let a = Ingestor::new(store.clone(), TABLE);
    let b = Ingestor::new(store.clone(), TABLE);
    let fa = a
        .write_batches(records("alpha", PER_WRITER), &routing, policy)
        .await
        .expect("writer a: encode and put");
    let fb = b
        .write_batches(records("beta", PER_WRITER), &routing, policy)
        .await
        .expect("writer b: encode and put");

    // Both writers commit from the same manifest state: this is the lost-update
    // window the CAS exists to close.
    let (ra, rb) = tokio::join!(a.commit_files(&fa), b.commit_files(&fb));
    ra.expect("writer a: commit");
    rb.expect("writer b: commit");

    let manifest = a.load_manifest().await.expect("loading the manifest");
    let paths: HashSet<&str> = manifest.files.iter().map(|f| f.path.as_str()).collect();
    for f in fa.iter().chain(fb.iter()) {
        assert!(
            paths.contains(f.path.as_str()),
            "{} was dropped by a concurrent commit",
            f.path
        );
    }
    assert_eq!(
        manifest.files.len(),
        fa.len() + fb.len(),
        "the manifest must hold every file from both writers exactly once"
    );
    assert_eq!(
        manifest.total_rows(),
        (2 * PER_WRITER) as u64,
        "no rows lost across two concurrent commits"
    );
}

/// N writers, all acked, every row still readable afterwards — the MinIO
/// counterpart of `concurrent_ingests_preserve_all_rows`, which can only prove
/// this in-process.
///
/// A genuine race, and deliberately so: it is the production shape (several
/// replicas encoding and committing into one bucket) and the assertion is the
/// property that must hold under any interleaving — every acked row is present.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a live S3 endpoint (Frostbyte or MinIO): CI-only lane"]
async fn concurrent_writers_preserve_all_rows() {
    const TABLE: &str = "issue-9/many-writers";
    const WRITERS: usize = 4;
    const PER_WRITER: usize = 250;

    let store = s3_store();
    reset(&store, TABLE).await;
    let routing = RoutingConfig::default();
    let policy = BatchPolicy {
        max_rows: 25,
        max_bytes: usize::MAX,
    };

    let mut tasks = Vec::new();
    for w in 0..WRITERS {
        let store = store.clone();
        let routing = routing.clone();
        tasks.push(tokio::spawn(async move {
            Ingestor::new(store, TABLE)
                .ingest(records(&format!("svc{w}"), PER_WRITER), &routing, policy)
                .await
                .expect("concurrent ingest")
        }));
    }
    let mut written: Vec<DataFile> = Vec::new();
    for t in tasks {
        written.extend(t.await.expect("writer task panicked"));
    }

    let manifest = Ingestor::new(store.clone(), TABLE)
        .load_manifest()
        .await
        .expect("loading the manifest");
    assert_eq!(
        manifest.files.len(),
        written.len(),
        "every acked file must appear in the manifest exactly once"
    );
    assert_eq!(
        manifest.total_rows(),
        (WRITERS * PER_WRITER) as u64,
        "no acked row lost across concurrent writers"
    );

    // "Queryable" at this layer means the bytes are really there: read every
    // manifest entry back through the store and decode it. A manifest claiming
    // rows that were never stored would pass the row count above.
    let mut decoded = 0u64;
    for f in &manifest.files {
        let bytes = store
            .get(&ObjPath::from(f.path.clone()))
            .await
            .unwrap_or_else(|e| panic!("reading {}: {e}", f.path))
            .bytes()
            .await
            .unwrap_or_else(|e| panic!("reading bytes of {}: {e}", f.path));
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap_or_else(|e| panic!("opening {} as parquet: {e}", f.path))
            .build()
            .unwrap_or_else(|e| panic!("building a reader for {}: {e}", f.path));
        let rows: u64 = reader
            .map(|batch| batch.expect("decoding a parquet batch").num_rows() as u64)
            .sum();
        assert_eq!(
            rows, f.rows,
            "{}: manifest claims {} rows, the file holds {rows}",
            f.path, f.rows
        );
        decoded += rows;
    }
    assert_eq!(
        decoded,
        (WRITERS * PER_WRITER) as u64,
        "every acked row must be readable back out of the bucket"
    );
}

/// Force two preparations to write different first bins for the same generation.
#[tokio::test]
#[ignore = "needs a live S3 endpoint (Frostbyte or MinIO): CI-only lane"]
async fn losing_compaction_cannot_overwrite_the_winning_bin() {
    const TABLE: &str = "issue-58/competing-compactors";
    let store = s3_store();
    reset(&store, TABLE).await;
    let winner = Ingestor::new(store.clone(), TABLE);
    let loser = Ingestor::new(store.clone(), TABLE);
    const TAIL_MARKER: &str = "quartz-zebra";
    let mut rows = records("api", 6);
    for row in &mut rows[4..] {
        row.message.push(' ');
        row.message.push_str(TAIL_MARKER);
    }
    let inputs = winner
        .ingest(
            rows.clone(),
            &RoutingConfig::default(),
            BatchPolicy {
                max_rows: 2,
                max_bytes: usize::MAX,
            },
        )
        .await
        .unwrap();
    assert_eq!(inputs.len(), 3);
    let generation = winner.load_manifest().await.unwrap().compaction_gen;

    // Both preparations see the same manifest. The first writes a four-row
    // bin and leaves the last input alone. The second writes a six-row bin.
    // If keys only encode generation and sequence, the second PUT clobbers
    // the first even though the second compactor never publishes.
    let first_two_bytes = inputs[0].bytes + inputs[1].bytes;
    let four_rows = winner
        .prepare_compaction(first_two_bytes, usize::MAX)
        .await
        .unwrap();
    let six_rows = loser
        .prepare_compaction(u64::MAX, usize::MAX)
        .await
        .unwrap();
    assert!(winner
        .publish_compaction(four_rows)
        .await
        .unwrap()
        .is_some());
    assert!(loser.publish_compaction(six_rows).await.unwrap().is_none());

    let manifest = loser.load_manifest_with_trigrams().await.unwrap();
    assert_eq!(manifest.compaction_gen, generation + 1);
    assert_eq!(manifest.files.len(), 2);
    assert_eq!(manifest.files[1].path, inputs[2].path);
    // A stale index from the losing six-row bin also matches all four winning
    // rows. Only the untouched input should match the tail marker.
    let tail_pred = [verdigris_core::manifest::Predicate::message_contains(
        TAIL_MARKER,
    )];
    assert!(!manifest.files[0].may_match(&tail_pred));
    assert!(manifest.files[1].may_match(&tail_pred));
    for (file, expected) in manifest.files.iter().zip([&rows[..4], &rows[4..]]) {
        let bytes = store
            .get(&ObjPath::from(file.path.as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(file.bytes, bytes.len() as u64);
        assert_eq!(file.rows, expected.len() as u64);
        assert_eq!(file.min_ts, expected.first().unwrap().ts_millis);
        assert_eq!(file.max_ts, expected.last().unwrap().ts_millis);
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
        assert_eq!(file.row_groups, reader.metadata().num_row_groups() as u64);
        let batches = reader
            .build()
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let expected_batch = verdigris_ingest::encode::records_to_batch(expected).unwrap();
        let actual = arrow::compute::concat_batches(&expected_batch.schema(), &batches).unwrap();
        assert_eq!(actual, expected_batch, "decoded rows in {}", file.path);
        assert!(
            file.message_trigrams.is_some(),
            "missing index for {}",
            file.path
        );
        for row in expected {
            let pred = verdigris_core::manifest::Predicate::message_contains(&row.message);
            assert!(
                file.may_match(&[pred]),
                "indexed file excluded a stored row"
            );
        }
    }
}

/// Exercise the split publish API: a writer may already have uploaded its bytes
/// when a different process compacts, and that writer can resume afterwards.
async fn replay_across_reclamation(store: Store, table: &str) {
    let writer = Ingestor::new(store.clone(), table);
    let maintainer = Ingestor::new(store.clone(), table);
    let routing = RoutingConfig::default();
    let policy = BatchPolicy::default();
    for service in ["alpha", "beta"] {
        writer
            .ingest(records(service, 8), &routing, policy)
            .await
            .unwrap();
    }
    let replay = writer
        .write_batches(records("alpha", 8), &routing, policy)
        .await
        .unwrap();
    assert_eq!(replay.len(), 1);
    let expected = store
        .get(&ObjPath::from(replay[0].path.clone()))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    maintainer.compact(u64::MAX).await.unwrap();
    assert!(maintainer
        .load_manifest()
        .await
        .unwrap()
        .retired
        .iter()
        .any(|f| f.path == replay[0].path));

    writer.commit_files(&replay).await.unwrap();
    // A restarted sweeper can drain all tombstones, independently of writer locks.
    let restarted = Ingestor::new(store.clone(), table);
    restarted.reclaim_retired(0).await.unwrap();
    let manifest = restarted.load_manifest().await.unwrap();
    assert_eq!(manifest.total_rows(), 24);
    let live = manifest.files.iter().find(|f| f.is_ingest_part()).unwrap();
    let bytes = store
        .get(&ObjPath::from(live.path.clone()))
        .await
        .expect("reclamation deleted the republished live Parquet file")
        .bytes()
        .await
        .unwrap();
    assert_eq!(bytes, expected);
    for file in &manifest.files {
        store.head(&ObjPath::from(file.path.clone())).await.unwrap();
    }
}

#[tokio::test]
async fn republished_part_survives_reclamation_in_memory() {
    replay_across_reclamation(
        std::sync::Arc::new(object_store::memory::InMemory::new()),
        "replay",
    )
    .await;
}

#[tokio::test]
#[ignore = "needs a live S3-compatible endpoint: CI-only lane"]
async fn republished_part_survives_minio_reclamation() {
    const TABLE: &str = "issue-59/replay";
    let store = s3_store();
    reset(&store, TABLE).await;
    replay_across_reclamation(store, TABLE).await;
}

#[tokio::test]
async fn cached_upload_layout_does_not_read_the_manifest_per_batch() {
    use verdigris_ingest::phases::{IngestPhase, IngestPhaseMetrics};
    let store: Store = std::sync::Arc::new(object_store::memory::InMemory::new());
    let phases = std::sync::Arc::new(IngestPhaseMetrics::default());
    let writer = Ingestor::new(store, "reads").with_phase_metrics(phases.clone());
    let routing = RoutingConfig::default();
    let policy = BatchPolicy::default();
    for i in 0..4 {
        writer
            .ingest(records(&format!("service-{i}"), 8), &routing, policy)
            .await
            .unwrap();
    }
    // Four publication reads plus the single cold read that initializes upload placement.
    assert_eq!(phases.totals(IngestPhase::ManifestRead).2, 5);
    writer
        .write_batches(records("later", 8), &routing, policy)
        .await
        .unwrap();
    assert_eq!(phases.totals(IngestPhase::ManifestRead).2, 5);
}
