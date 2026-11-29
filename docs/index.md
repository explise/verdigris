---
title: Verdigris
template: product.html
description: Query your logs in S3 with SQL. Verdigris is an open-source log engine that stores Parquet in your bucket and estimates what a scan will cost.
---

<section class="intro" markdown>
<p class="release"><i></i> Open-source log engine <span>Alpha</span></p>

# Log analytics on <em>your S3.</em>

Send logs to your bucket as Parquet. Search them with SQL and see the estimated retrieval cost before you run a query.

[Get started locally →](getting-started.md#evaluate-locally){ .primary }
[View on GitHub ↗](https://github.com/explise/verdigris){ .secondary }

</section>

<section class="showcase" aria-label="Product tour">
<div class="tour-bar"><strong>Product tour</strong><div class="controls" aria-label="Select a product view" hidden><button type="button" data-view="logs" aria-pressed="true">Logs explorer</button><button type="button" data-view="storage" aria-pressed="false">Storage tiers</button></div></div>
<figure id="logs"><a href="assets/explorer-logs.webp" aria-label="Open the full-size Logs explorer screenshot"><img src="assets/explorer-logs.webp" width="1280" height="720" alt="Verdigris Logs explorer with a query editor, a scan estimate, an activity histogram, and matching log events."></a><figcaption>Logs explorer <span>Demo data · Select image to enlarge</span></figcaption></figure>
<figure id="storage" hidden><a href="assets/explorer-storage.webp" aria-label="Open the full-size storage tiers screenshot"><img loading="lazy" src="assets/explorer-storage.webp" width="1280" height="720" alt="Verdigris storage view showing hot, warm, and cold tiers, object counts, and lifecycle policy."></a><figcaption>Storage tiers <span>Demo data · Select image to enlarge</span></figcaption></figure>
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

<section class="deploy" markdown>
<div markdown>

## Run Verdigris

Start locally with sample logs, or connect your own bucket on EKS.

</div>
[Local quickstart →](getting-started.md#evaluate-locally){ .primary }
[Install on EKS →](install.md){ .secondary }
</section>
