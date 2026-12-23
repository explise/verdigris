---
template: home.html
description: Verdigris is an open-source log engine that stores logs as Parquet in your own S3 bucket and queries them in place with SQL.
# Chronological warm samples in ms from issue63/matched-20m/trial-2-vdg.json.gz (79902345).
trace_ms: [
  15.31, 17.25, 18.69, 29.11, 16.63, 17.15, 12.32, 15.23, 16.42, 18.55,
  16.79, 14.14, 17.90, 16.63, 15.54, 16.29, 14.83, 16.50, 17.74, 16.48,
  29.10, 17.89, 12.55, 15.17, 18.49, 18.61, 16.54, 14.08, 19.48, 16.78,
  15.59, 16.23, 14.83, 16.68, 17.92, 16.85, 15.78, 27.87, 12.91, 15.51,
  16.24, 19.57, 16.71, 14.04, 18.34, 17.00, 15.04, 16.43, 15.02, 17.11,
  17.74, 16.46, 15.89, 16.92, 12.74, 26.79, 18.12, 18.93, 16.72, 14.15,
  18.40, 16.64, 15.03, 16.12, 15.13, 16.58, 18.17, 18.66, 15.60, 16.84,
  12.67, 15.65, 24.51, 27.17, 16.36, 14.05, 18.06, 16.71, 15.07, 16.50,
  14.76, 16.69, 18.34, 18.00, 16.27, 16.61, 12.56, 15.48, 16.97, 33.61,
  18.74, 14.98, 18.46, 16.75, 14.93, 16.45, 15.01, 16.79, 18.45, 16.80,
]
hide:
  - navigation
  - toc
  - footer
---

<section class="product-row" aria-labelledby="architecture" markdown>
<div class="explanation" markdown>

## From log line to SQL { #architecture }

Send events over HTTP or OpenTelemetry. Verdigris batches them into compressed Parquet files in your bucket and records the time range of each file.

Run a search or write SQL. Apache DataFusion reads the matching files in place.

[Read the architecture guide :material-arrow-right:](design.md#architecture-at-a-glance){ .vdg-text-link }

</div>
<div class="example-code" markdown>

=== "SQL"

    ```sql
    SELECT service, count(*) AS errors
    FROM logs
    WHERE level = 'ERROR'
    GROUP BY service
    ORDER BY errors DESC
    ```

    Rank services by the number of errors.

=== "Log search"

    ```text
    service:auth level:error | last 1h
    ```

    Inspect recent errors from the authentication service.

=== "Scan estimate"

    ```bash
    curl http://localhost:8080/v1/query/estimate \
      -H 'Content-Type: application/json' \
      -d '{
        "sql": "service:auth level:error | last 1h",
        "tiers": ["hot", "warm"]
      }'
    ```

    Preview the scan size and retrieval charge before running it.

</div>
</section>

<section class="costs" id="cost" markdown>
<div class="explanation" markdown>

## See what a query will read

Verdigris skips files outside your time window. Before a scan, it estimates retrieval charges and flags archived files that need a restore.

[How estimates work :material-arrow-right:](cost.md#the-pre-query-cost-estimator){ .vdg-text-link }

</div>
<div class="calculator">
<div class="pruning" hidden>
  <div class="estimate-head"><strong>Query window</strong><span>One hour of logs</span></div>
  <div class="window" role="group" aria-label="Example query window">
    <button type="button" data-minutes="5" aria-pressed="true">5 min</button>
    <button type="button" data-minutes="15" aria-pressed="false">15 min</button>
    <button type="button" data-minutes="60" aria-pressed="false">1 hour</button>
  </div>
  <div class="file-strip" aria-hidden="true"></div>
  <output aria-live="polite"></output>
</div>
<div class="estimate" hidden>
  <div class="estimate-head"><strong>Retrieval estimate</strong><span>Example</span></div>
  <div class="tiers" role="group" aria-label="Storage class for the example">
    <button type="button" data-rate="0" data-storage="S3 Standard" aria-pressed="false">Hot</button>
    <button type="button" data-rate="0.03" data-storage="Glacier Instant Retrieval" aria-pressed="true">Warm</button>
    <button type="button" data-rate="0.01" data-storage="Glacier Flexible · Standard restore (3–5 h)" aria-pressed="false">Cold</button>
  </div>
  <label for="scan-size">Size per file <output for="scan-size">100 GiB</output></label>
  <input id="scan-size" type="range" min="1" max="1000" value="100">
  <div class="estimate-total"><span>Glacier Instant Retrieval</span><output aria-live="polite">$3.00</output></div>
  <small>Retrieval only. Storage, requests and compute are extra.</small>
</div>
</div>
</section>

<section class="start" markdown>
<div markdown>

## Run Verdigris

Explore sample data on your laptop or connect your first log source.

</div>
<div class="start-links" markdown>

- :material-console: [Quickstart](getting-started.md)
- :material-transit-connection-variant: [Send your logs](sending-logs.md)
- :material-kubernetes: [Deploy on EKS](install.md)

</div>
</section>

<footer id="where-to-next" class="directory" aria-label="Documentation" markdown>
<div class="signature" markdown>

![Verdigris](assets/logo.svg) Verdigris

[Alpha](design.md#status){ #status } · [Apache 2.0](https://github.com/explise/verdigris/blob/main/LICENSE)

</div>
<div markdown>

### Guides

- [Quickstart](getting-started.md)
- [Benchmarks](benchmarks.md)
- [Sending logs](sending-logs.md)
- [Querying](querying.md)
- [Cost and storage tiers](cost.md)

</div>
<div markdown>

### Reference { #reference }

- [HTTP API](API.md)
- [Configuration](configuration.md)
- [Installation](install.md)
- [Frequently asked questions](faq.md)

</div>
<div markdown>

### Engineering

- [How Verdigris works](design.md){ #design-constraints }
- [Architecture](ARCHITECTURE.md){ #architecture-at-a-glance }
- [Engineering trade-offs](design.md#the-interesting-problems){ #the-interesting-problems }
- [Deterministic simulation](dst-architecture.md)
- [Contributing](contributing.md)

</div>
</footer>
