# Query benchmarks

## 20 million logs on MinIO

The homepage shows **trial 2 of 3**. An exact trace lookup returned one
matching row in **16.63 ms at p50** and **26.79 ms at p95**. Each bar on the homepage
represents one of the 100 requests, in order. Bars at or above p95 use the
second color. All five workloads used the same generated log corpus.

| Verdigris query | What the query returns | p50 (ms) | p95 (ms) |
|:----------------|:-----------------------|---------:|---------:|
| Trace hit | One row for a known ID | 16.63 | 26.79 |
| Trace miss | No rows for an absent ID | 5.59 | 6.38 |
| Cross-tier trace | One row from each of three tiers | 22.87 | 34.25 |
| Service search | 200 newest checkout errors | 106.90 | 121.68 |
| Minute aggregation | Total and error counts per minute from raw logs | 416.23 | 446.07 |

The harness ran each deployment separately with 4 CPUs and 6 GiB of memory.
Verdigris and disk-backed MinIO each received half that budget. The harness
sent ten warmups per query shape, timed the next 100 requests on one
connection and checked the results outside the timed interval. The median
is p50. The 95th fastest request out of 100 gives p95.

These measurements cover a synthetic dataset with local object storage
and durable audit acknowledgements. AWS S3 latency and concurrent query
performance require separate measurements.

### Verdigris across all three trials

The same 20 million logs went into each fresh deployment. Each range
shows the fastest and slowest trial for that percentile.

| Query | p50 (ms) | p95 (ms) |
|:------|---------:|---------:|
| Trace hit | 13.11–18.14 | 18.68–26.79 |
| Trace miss | 4.34–6.57 | 4.48–7.72 |
| Cross-tier trace | 19.60–26.48 | 28.62–36.19 |
| Service search | 92.05–119.59 | 104.47–133.38 |
| Minute aggregation | 367.05–464.89 | 388.72–485.53 |

### How the engines compared

Each range spans the **warm p95** from three fresh deployments. We rotated
the order of the engines between trials. On this workload, both other
engines were faster at service search and raw aggregation.

| Query (ms) | Verdigris + MinIO | ClickHouse | VictoriaLogs |
|:-----------|------------------:|-----------:|-------------:|
| Trace hit | 18.68–26.79 | 119.06–199.66 | 4.61–7.22 |
| Trace miss | 4.48–7.72 | 1.95–2.63 | 3.85–5.74 |
| Cross-tier trace | 28.62–36.19 | 6.11–8.64 | 5.57–7.77 |
| Service search | 104.47–133.38 | 3.99–6.90 | 30.73–39.96 |
| Minute aggregation | 388.72–485.53 | 166.00–233.60 | 142.76–228.41 |

The trace test rotated through 16 known IDs. The warmups covered only ten.
In trials 2 and 3 the first visits to the other six IDs were the only
ClickHouse requests above 100 ms. Its p95 for the remaining 94 repeat
lookups was 3.87 ms and 5.07 ms respectively. The first trial preserved
only sorted timings.

[Inspect all three trials and raw request timings](https://github.com/explise/verdigris/blob/7990234517f2b959f247dbc47fbb50f4b85edcba/bench/results/issue63/matched-20m/README.md)
or [read the comparison method](https://github.com/explise/verdigris/blob/7990234517f2b959f247dbc47fbb50f4b85edcba/bench/compare/logs/README.md).

## Earlier one-million-log benchmark

On November 27, 2026, we measured three query shapes on one million generated
log events. All three engines returned the expected results. ClickHouse and
VictoriaLogs both finished faster than Verdigris at the median for every query.

### Warm latency

Each cell shows **p50 / p95 in milliseconds** across 30 measured requests after
three warmups. Verdigris used a shared object-store client.

| Deployment | Service search | Trace lookup | Minute aggregation |
|:-----------|---------------:|-------------:|-------------------:|
| Verdigris + MinIO | 28.5 / 30.3 | 23.8 / 25.2 | 31.0 / 36.5 |
| ClickHouse | 4.6 / 5.1 | 2.9 / 3.9 | 7.2 / 8.1 |
| VictoriaLogs | 8.9 / 10.1 | 1.6 / 2.2 | 5.5 / 6.5 |

The host ran one deployment at a time. Verdigris and MinIO each had 4 CPUs and
3 GiB of memory. Each other engine used the full 8 CPUs and 6 GiB with local
storage. The results include the cost of accessing MinIO over HTTP. They do
not predict latency on AWS S3 or under concurrent load.

### Reproduce the one-million-log workload { #reproduce-the-workload }

From a checkout containing the log comparison harness, run the following
on a dedicated Docker host with Python 3. The runner builds the current
Verdigris source. Choose an unused output directory to preserve older results.

```bash
ROWS=1000000 BATCH_ROWS=10000 THREADS=4 WARMUP=3 ITERATIONS=30 \
  OUT=bench/results/compare-logs/new-run bash bench/compare/logs/run.sh
```

The driver generates the same 50-minute corpus for each engine and waits for
all rows to become visible. Each service search must return the latest 200
checkout errors from 5,883 matches. Each trace lookup must return the single
expected row. The aggregate checks both counts in each minute bucket, totaling
1,000,000 events and 58,824 errors.

The driver times requests on a warm connection after maintenance, then reports
the median and nearest-rank p95. Ingest timings are separate. See
`bench/results/compare-logs/matched-2026-11-27/` for the recorded runs.
The comparison used the shared-store run for Verdigris and the baseline run for
the other engines. The working tree had local edits, so a rebuild can reproduce
the workload but may differ from the measured binaries.
