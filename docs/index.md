---
title: Verdigris
template: product.html
description: Query your logs in S3 with SQL. Verdigris is an open-source log engine that stores Parquet in your bucket and estimates what a scan will cost.
---

<section class="hero" markdown>
<div class="signal" aria-hidden="true"><canvas></canvas></div>
<div class="lead" markdown>
<p class="release"><i></i> Verdigris <span>Open-source log engine</span></p>

# Investigate logs<br>where they live.

Search Parquet logs in your own S3 bucket with SQL. See what a query will scan and what retrieval could cost before you run it.

[Get started locally →](getting-started.md#evaluate-locally){ .primary }
[Explore a query ↓](#explore){ .secondary }

</div>
</section>

<section class="lab" id="explore" aria-labelledby="lab-heading">
<div class="lab-head"><div><small>Interactive example</small><h2 id="lab-heading">Trace a checkout error.</h2></div><button class="playback" hidden type="button">Pause walkthrough</button></div>
<div class="instrument">
<div class="toolbar"><strong>Query explorer</strong><span>Sample dataset</span></div>
<div class="filters" hidden aria-label="Query scope"><button type="button" aria-pressed="true">All events</button><button type="button" aria-pressed="false">Checkout</button><button type="button" aria-pressed="false">Errors only</button></div>
<div class="readout"><div><small>SQL</small><pre><code id="statement">SELECT * FROM logs</code></pre></div><div><small>Estimated scan</small><strong id="scan">96 MiB</strong></div></div>
<div class="files" aria-label="Selected Parquet files"><span id="file-count">12 of 12 files</span><div class="file-map" aria-hidden="true"></div></div>
<div class="events"><small>Matching events</small><div id="event-list"><p>Checkout, gateway, and worker events from the sample files.</p></div></div>
</div>
</section>

<section class="workflow" aria-label="Storage and query workflow" markdown>
<div markdown>

## From collector to query

Send events over HTTP or OTLP. Verdigris batches them into Parquet files in S3. Apache DataFusion reads the files selected for your query.

[Connect a collector →](sending-logs.md)

</div>
<div class="query" markdown>
<p>Find errors by service <span>SQL</span></p>

```sql
SELECT service, count(*) AS errors
FROM logs
WHERE level = 'ERROR'
GROUP BY service
ORDER BY errors DESC;
```

</div>
</section>

<section class="product-views" aria-label="Application screenshots" markdown>

## Inside Verdigris

<div class="screens">
<figure><a href="assets/explorer-logs.webp"><img loading="lazy" width="1280" height="720" src="assets/explorer-logs.webp" alt="Enlarge the Logs explorer with sample query results and an activity histogram."></a><figcaption>Logs explorer</figcaption></figure>
<figure><a href="assets/explorer-storage.webp"><img loading="lazy" width="1280" height="720" src="assets/explorer-storage.webp" alt="Enlarge the storage console showing sample hot, warm, and cold tiers."></a><figcaption>Storage tiers</figcaption></figure>
</div>
</section>

<section class="deploy" markdown>
<div markdown>

## Run Verdigris

Start locally with sample logs, or connect your own bucket on EKS.

</div>
[Local quickstart →](getting-started.md#evaluate-locally){ .primary }
[Install on EKS →](install.md){ .secondary }
</section>
