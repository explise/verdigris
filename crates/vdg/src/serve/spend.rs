//! Daily storage samples and estimated retrieval recorded by durable query audit.
use super::*;
use std::collections::BTreeMap;

const DAY_MS: u64 = 86_400_000;
const KEEP_DAYS: u64 = 90;
pub(super) type Samples = BTreeMap<u64, [f64; 3]>;

pub(super) fn monthly_by_tier(m: &Manifest) -> [f64; 3] {
    let mut bytes = [0_u64; 3];
    for file in &m.files {
        bytes[file.tier.index()] += file.bytes;
    }
    Tier::ALL.map(|tier| {
        bytes[tier.index()] as f64 / cost::GIB
            * cost::storage_usd_per_gib_month(tier.default_class())
    })
}

// Fixed-size directory partitions bound a 90-day read to at most four listings.
fn prefix(table: &str, partition: u64) -> ObjPath {
    ObjPath::from(format!("{table}/_metadata/spend/{partition}"))
}

/// Immutable daily records use the same Create precondition on MinIO and local filesystems.
async fn sample(s: &Store, table: &str, clock: &dyn Clock) -> anyhow::Result<()> {
    let day = clock.now_millis() / DAY_MS;
    let path = prefix(table, day / 32).child(day.to_string());
    let m = verdigris_ingest::Ingestor::new(s.clone(), table)
        .load_manifest()
        .await?;
    let data = serde_json::to_vec(&monthly_by_tier(&m).map(|usd| usd / 30.0))?;
    match s
        .put_opts(
            &path,
            data.into(),
            PutOptions {
                mode: PutMode::Create,
                ..Default::default()
            },
        )
        .await
    {
        Ok(_)
        | Err(
            object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. },
        ) => Ok(()),
        Err(e) => Err(e).context("creating immutable daily storage sample"),
    }
}

async fn load(
    s: &Store,
    table: &str,
    first: u64,
    today: u64,
    cache: &tokio::sync::Mutex<Samples>,
) -> anyhow::Result<Samples> {
    let cached = cache.lock().await.clone();
    let mut selected = Samples::new();
    for part in first / 32..=today / 32 {
        let result = s.list_with_delimiter(Some(&prefix(table, part))).await?;
        for obj in result.objects {
            let Some(day) = obj
                .location
                .filename()
                .and_then(|key| key.parse::<u64>().ok())
            else {
                continue;
            };
            if !(first..=today).contains(&day) || day / 32 != part {
                continue;
            }
            let by_tier = match cached.get(&day) {
                Some(value) => *value,
                None => serde_json::from_slice(&s.get(&obj.location).await?.bytes().await?)
                    .context("parsing daily storage sample")?,
            };
            selected.insert(day, by_tier);
        }
    }
    let mut cache = cache.lock().await;
    cache.extend(&selected);
    cache.retain(|day, _| *day >= today.saturating_sub(KEEP_DAYS - 1) && *day <= today);
    Ok(selected)
}

pub(super) async fn writer(store: Store, table: Arc<String>, clock: Arc<dyn Clock>) {
    loop {
        let day = clock.now_millis() / DAY_MS;
        let delay_ms = match sample(&store, &table, clock.as_ref()).await {
            Ok(()) => day
                .saturating_add(1)
                .saturating_mul(DAY_MS)
                .saturating_sub(clock.now_millis())
                .max(1),
            Err(e) => {
                tracing::warn!(error = %e, "daily storage sample failed; will retry");
                60_000
            }
        };
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
    }
}

// The same CAS that evicts rows from the bounded audit preserves their totals.
// Existing documents start with only their retained audit records available.
pub(super) fn retire_cost(totals: &mut BTreeMap<u64, f64>, record: &QueryRecord) {
    if let Ok(timestamp) = u64::try_from(record.ts_millis) {
        let day = timestamp / DAY_MS;
        *totals.entry(day).or_default() += record.cost_usd;
        let newest = *totals.last_key_value().expect("inserted audit day").0;
        while totals
            .first_key_value()
            .is_some_and(|(d, _)| *d < newest.saturating_sub(KEEP_DAYS - 1))
        {
            totals.pop_first();
        }
    }
}

pub(super) async fn history(
    s: &Store,
    table: &str,
    now_ms: u64,
    days: u32,
    cache: &tokio::sync::Mutex<Samples>,
) -> anyhow::Result<(Vec<f64>, Vec<u64>)> {
    let today = now_ms / DAY_MS;
    let first = today.saturating_sub(u64::from(days).clamp(1, KEEP_DAYS) - 1);
    let samples = load(s, table, first, today, cache).await?;
    let (bytes, _) = read_audit(s, table).await?;
    let audit = if bytes.is_empty() {
        AuditDoc::default()
    } else {
        serde_json::from_slice(&bytes).context("parsing spend audit history")?
    };
    let mut retrieval = audit.evicted_retrieval_usd;
    for rec in audit.queries {
        if let Ok(ms) = u64::try_from(rec.ts_millis) {
            *retrieval.entry(ms / DAY_MS).or_default() += rec.cost_usd;
        }
    }
    Ok(samples
        .range(first..=today)
        .map(|(&day, by_tier)| {
            (
                by_tier.iter().sum::<f64>() + retrieval.get(&day).copied().unwrap_or_default(),
                day * DAY_MS,
            )
        })
        .unzip())
}

#[cfg(test)]
mod tests {
    use super::*;
    use verdigris_core::clock::SimClock;

    #[tokio::test]
    async fn storage_samples_survive_restart_and_window_by_utc_day() {
        let store: Store = Arc::new(object_store::memory::InMemory::new());
        let table = "daily";
        let clock = SimClock::new(10 * DAY_MS);
        let ing = verdigris_ingest::Ingestor::new(store.clone(), table);
        let files = ing
            .ingest(
                verdigris_ingest::generate::generate(100, 42, 0),
                &Default::default(),
                Default::default(),
            )
            .await
            .unwrap();
        let expected: f64 = files
            .iter()
            .map(|f| {
                f.bytes as f64 / cost::GIB * cost::storage_usd_per_gib_month(f.tier.default_class())
                    / 30.0
            })
            .sum();
        for day in 0..30 {
            sample(&store, table, &clock).await.unwrap();
            if day < 29 {
                clock.advance(DAY_MS);
            }
        }
        // A writer restarting mid-day cannot replace the earlier storage sample.
        ing.ingest(
            verdigris_ingest::generate::generate(100, 43, 0),
            &Default::default(),
            Default::default(),
        )
        .await
        .unwrap();
        let (left, right) =
            tokio::join!(sample(&store, table, &clock), sample(&store, table, &clock));
        left.unwrap();
        right.unwrap();

        for (days, expected_len) in [(7, 7), (30, 30), (90, 30)] {
            let (series, dates) =
                history(&store, table, clock.now_millis(), days, &Default::default())
                    .await
                    .unwrap();
            assert_eq!(dates.len(), expected_len);
            assert!(dates.windows(2).all(|pair| pair[1] - pair[0] == DAY_MS));
            assert!(series.iter().all(|value| (value - expected).abs() < 1e-18));
        }
        clock.advance(2 * DAY_MS);
        sample(&store, table, &clock).await.unwrap();
        let (series, dates) = history(&store, table, clock.now_millis(), 7, &Default::default())
            .await
            .unwrap();
        assert_eq!(dates.len(), 6);
        assert!(!dates.contains(&(clock.now_millis() - DAY_MS)));
        assert!(series.last().unwrap() > &expected);
    }

    #[tokio::test]
    async fn retrieval_totals_include_evicted_and_retained_records_once() {
        let s: Store = Arc::new(object_store::memory::InMemory::new());
        let table = "retrieval";
        let clock = SimClock::new(DAY_MS);
        sample(&s, table, &clock).await.unwrap();
        let rec = |i: usize| QueryRecord {
            id: i.to_string(),
            ts_millis: DAY_MS as i64,
            user: "u".into(),
            sql: "select 1".into(),
            scanned_bytes: 0,
            cost_usd: 0.25,
            tier: "warm".into(),
        };
        // Start from a legacy audit document with no daily counters.
        let legacy: Vec<_> = (0..QUERY_HISTORY_CAP).map(rec).collect();
        s.put(
            &audit_path(table),
            serde_json::to_vec(&json!({"queries": legacy}))
                .unwrap()
                .into(),
        )
        .await
        .unwrap();
        let last = rec(QUERY_HISTORY_CAP);
        let mut timing = AuditBatchTiming::default();
        commit_audit_batch(
            &s,
            table,
            &mut None,
            vec![last.clone(), last.clone()],
            &clock,
            &mut timing,
        )
        .await
        .unwrap();
        append_audit(&s, table, last).await.unwrap();
        let (audit, _) = load_audit(&s, table).await.unwrap();
        assert_eq!(audit.queries.len(), QUERY_HISTORY_CAP);
        assert_eq!(audit.evicted_retrieval_usd[&1], 0.25);
        let (series, dates) = history(&s, table, clock.now_millis(), 7, &Default::default())
            .await
            .unwrap();
        assert_eq!(dates, [DAY_MS]);
        assert_eq!(series, [(QUERY_HISTORY_CAP + 1) as f64 * 0.25]);
    }
}
