---
title: Verdigris
template: product.html
description: Self-hosted log storage for S3. Keep logs in open Parquet files, query them with SQL, and estimate retrieval charges before you scan.
---

<section class="hero" markdown>
<div class="pitch" markdown>
<p class="edition">Open source <span> / </span> Alpha</p>

# Your logs.<br><em>Your bucket.</em>

Verdigris turns your S3 bucket into a SQL log store. Keep the data in Parquet and see what a query will scan before you run it.

[Try it locally →](getting-started.md#evaluate-locally){ .button }
[How it works ↓](#engine){ .quiet }

</div>
<figure class="specimen">
<img src="assets/log-strata.webp" width="1140" height="855" alt="An isometric landscape cut open to reveal layers of green and copper.">
<figcaption>Storage strata <span> / </span> Parquet on S3</figcaption>
</figure>
</section>

<section class="engine" id="engine" markdown>
<div markdown>

## Find the services<br>logging errors.

Query your stored logs in place with Apache DataFusion. Group by service, filter by severity, or follow a trace with SQL.

[Explore querying →](querying.md){ .quiet }

</div>
<div class="sample" markdown>
<p>Example query <span>SQL</span></p>

```sql
SELECT service, COUNT(*) AS errors
FROM logs
WHERE level = 'ERROR'
GROUP BY service
ORDER BY errors DESC;
```

</div>
</section>

<section class="details" aria-label="Storage and scan costs" markdown>
<div markdown>

## Inside your bucket

Verdigris batches incoming events into compressed Parquet files. A manifest tracks the files, and compaction merges small writes over time.

[Read the architecture →](ARCHITECTURE.md)

</div>
<div markdown>

## Before you scan

Estimate how many bytes a query will read and what retrieval may cost. The estimate uses the same file selection rules as the query engine.

[Understand scan costs →](cost.md)

</div>
</section>
