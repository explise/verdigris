//! Benchmark-only known-cutoff and adaptive native scan comparisons.
use std::{collections::HashMap, sync::Arc, time::Instant};

use anyhow::{ensure, Context};
use object_store::{aws::AmazonS3Builder, ObjectStore};
use serde_json::{json, Value};
use verdigris_core::{clock::SimClock, manifest::Manifest};
use verdigris_query::{
    engine::{query_table_json_cached, query_table_json_profiled, QueryCache, QueryLimits},
    index::IndexedFile,
    profile::QueryProfile,
};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let manifest: Manifest =
        serde_json::from_slice(&std::fs::read("/evidence/search-manifest.json")?)?;
    let bounds: Value = serde_json::from_slice(&std::fs::read("/reports/row-group-bounds.json")?)?;
    let store: Arc<dyn ObjectStore> = Arc::new(
        AmazonS3Builder::new()
            .with_bucket_name("verdigris")
            .with_region("us-east-1")
            .with_endpoint("http://minio:9000")
            .with_allow_http(true)
            .with_access_key_id("minioadmin")
            .with_secret_access_key("minioadmin")
            .build()?,
    );
    let groups = bounds["row_groups"]
        .as_array()
        .context("missing group bounds")?;
    let limits = QueryLimits {
        target_partitions: 2,
        ..QueryLimits::default()
    };
    let full: Vec<_> = manifest.files.iter().map(IndexedFile::whole).collect();
    ensure!(!full.is_empty(), "fixture has no files");
    let end = manifest.files.iter().map(|file| file.max_ts).max().unwrap();
    let mut result = serde_json::Map::new();
    for (case, predicate) in [
        ("dense", String::new()),
        ("sparse", format!(" AND (ts < to_timestamp_millis({}) OR message = 'benchmark sparse-fixture sentinel')", end - 300_000)),
    ] {
        let cutoff = bounds["oracle"][case]["exact_kth_ts_ms"].as_i64().context("missing cutoff")?;
        let mut by_file: HashMap<&str, Vec<(usize, bool)>> = HashMap::new();
        for group in groups {
            let key = group["file"].as_str().context("missing group file")?;
            let index = group["group"].as_u64().context("missing group index")? as usize;
            let keep = group["max_ts"].as_i64().is_none_or(|max| max >= cutoff);
            by_file.entry(key).or_default().push((index, keep));
        }
        let mut masked = full.clone();
        for file in &mut masked {
            let mut groups = by_file.remove(file.path.as_str()).context("missing file bounds")?;
            groups.sort_unstable_by_key(|group| group.0);
            ensure!(groups.iter().enumerate().all(|(i, group)| i == group.0), "incomplete group index");
            file.row_groups = Some(groups.into_iter().map(|(_, keep)| keep).collect());
        }
        ensure!(by_file.is_empty(), "bounds outside committed snapshot");
        let sql = format!("SELECT ts, CAST(ts AS BIGINT) AS ts_ms, level, service, status, message, trace_id, attrs_json FROM bench WHERE service = 'checkout' AND level = 'ERROR'{predicate} ORDER BY ts DESC LIMIT 200");
        let caches = [QueryCache::new(64 * 1024 * 1024), QueryCache::new(64 * 1024 * 1024)];
        let expected = query_table_json_cached(store.clone(), "bench", &full, &sql, &limits, Some(&caches[0])).await?;
        ensure!(expected.len() == 200, "incomplete fixture query");
        let arms = [&full, &masked];
        let mut ordered_groups = Vec::with_capacity(groups.len());
        for group in groups {
            let key = group["file"].as_str().context("missing group file")?;
            let index = full.iter().position(|file| file.path == key).context("unknown file")?;
            let ordinal = group["group"].as_u64().context("missing group index")? as usize;
            let max_ts = group["max_ts"].as_i64().unwrap_or(i64::MAX);
            ordered_groups.push((max_ts, index, ordinal));
        }
        ordered_groups.sort_unstable_by(|a, b| b.cmp(a));
        let adaptive_cache = QueryCache::new(64 * 1024 * 1024);
        let mut samples = [Vec::new(), Vec::new(), Vec::new()];
        let mut visited = 0;
        let mut waves = 0;
        for trial in 0..110 {
            for arm in (0..3).map(|i| (trial + i) % 3) {
                let started = Instant::now();
                let rows = if arm == 2 {
                    let (rows, groups, scans) =
                        adaptive_scan(store.clone(), &masked, &ordered_groups, &sql, &limits, &adaptive_cache).await?;
                    visited = groups;
                    waves = scans;
                    rows
                } else {
                    query_table_json_cached(store.clone(), "bench", arms[arm], &sql, &limits, Some(&caches[arm])).await?
                };
                let elapsed = started.elapsed().as_secs_f64() * 1000.0;
                ensure!(rows == expected, "different rows in {case}, arm {arm}");
                if trial >= 10 {
                    samples[arm].push(elapsed);
                }
            }
        }
        let mut reads = Vec::new();
        for arm in 0..2 {
            let mut profile = QueryProfile::new(Arc::new(SimClock::new(0)), 0, false);
            let rows = query_table_json_profiled(store.clone(), "bench", arms[arm], &sql, &limits, Some(&caches[arm]), Some(&mut profile)).await?;
            ensure!(rows == expected, "profile differs from reference");
            reads.push(profile.finish());
            samples[arm].sort_by(f64::total_cmp);
        }
        samples[2].sort_by(f64::total_cmp);
        result.insert(case.to_string(), json!({
            "baseline_p95_ms": samples[0][94],
            "mask_p95_ms": samples[1][94],
            "adaptive_p95_ms": samples[2][94],
            "adaptive_groups": visited,
            "adaptive_waves": waves,
            "baseline_read_profile": reads[0],
            "mask_read_profile": reads[1],
            "sorted_samples_ms": samples,
            "exact_full_rows": true
        }));
    }
    println!("{}", serde_json::to_string_pretty(&result)?);
    Ok(())
}

async fn adaptive_scan(
    store: Arc<dyn ObjectStore>,
    shape: &[IndexedFile],
    groups: &[(i64, usize, usize)],
    sql: &str,
    limits: &QueryLimits,
    cache: &QueryCache,
) -> anyhow::Result<(Vec<Value>, usize, usize)> {
    let mut best = Vec::new();
    let mut visited = 0;
    let mut waves = 0;
    let mut width = 4;
    while visited < groups.len() {
        let end = (visited + width).min(groups.len());
        let mut masks = shape.to_vec();
        for file in &mut masks {
            file.row_groups
                .as_mut()
                .context("missing mask shape")?
                .fill(false);
        }
        for &(_, file, group) in &groups[visited..end] {
            masks[file].row_groups.as_mut().context("missing mask")?[group] = true;
        }
        let rows =
            query_table_json_cached(store.clone(), "bench", &masks, sql, limits, Some(cache))
                .await?;
        for row in rows {
            let stamp = row["ts_ms"]
                .as_i64()
                .context("fixture requires integer milliseconds")?;
            best.push((stamp, row));
        }
        best.sort_unstable_by(|a, b| b.0.cmp(&a.0));
        ensure!(
            best.windows(2).all(|w| w[0].0 != w[1].0),
            "fixture requires distinct timestamps"
        );
        best.truncate(200);
        visited = end;
        waves += 1;
        if best.len() == 200 && groups.get(visited).is_none_or(|next| next.0 < best[199].0) {
            break;
        }
        width = (width * 2).min(16);
    }
    Ok((
        best.into_iter().map(|(_, row)| row).collect(),
        visited,
        waves,
    ))
}
