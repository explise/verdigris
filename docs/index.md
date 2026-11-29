---
title: Verdigris
template: product.html
description: Query your logs in S3 with SQL. Verdigris is an open-source log engine that stores Parquet in your bucket and estimates what a scan will cost.
---

<section class="log-story" aria-label="Follow logs from ingestion to query results" markdown>
<div class="story-visual" aria-hidden="true">
<svg class="story-art" viewBox="0 0 640 500" focusable="false">
<defs>
<linearGradient id="metal" x2="1" y2="1" gradientUnits="objectBoundingBox"><stop stop-color="#435d55"/><stop offset=".5" stop-color="#213530"/><stop offset="1" stop-color="#132323"/></linearGradient>
<linearGradient id="vessel"><stop stop-color="#26473e"/><stop offset=".4" stop-color="#588b73"/><stop offset=".65" stop-color="#396a56"/><stop offset="1" stop-color="#1f3933"/></linearGradient>
<pattern id="dots" width="18" height="18" patternUnits="userSpaceOnUse"><circle cx="1" cy="1" r=".9" fill="#64837b" opacity=".42"/></pattern>
<radialGradient id="ambient"><stop stop-color="#2b5847" stop-opacity=".5"/><stop offset="1" stop-color="#101818" stop-opacity="0"/></radialGradient>
</defs>
<rect width="640" height="500" fill="url(#dots)"/><ellipse cx="322" cy="244" rx="314" ry="237" fill="url(#ambient)"/>
<g id="vessel-back" opacity="0"><ellipse cx="320" cy="344" rx="113" ry="29" fill="#102421" stroke="#93bfa1" stroke-width="2"/></g>
<g class="parquet-object" opacity="0"><path d="M-61 -72 H32 L61 -43 V72 H-61Z" fill="url(#metal)" stroke="#aacdb8"/><path d="M32 -72 V-43 H61" fill="none" stroke="#aacdb8"/><text x="-46" y="-34">PARQUET</text><path d="M-45 -13H39 M-45 0H39 M-45 13H39 M-45 26H39" stroke="#74a68d" stroke-width="4"/><text x="-46" y="54">hot / 01</text></g>
<g class="parquet-object" opacity="0"><path d="M-61 -72 H32 L61 -43 V72 H-61Z" fill="url(#metal)" stroke="#d4a887"/><path d="M32 -72 V-43 H61" fill="none" stroke="#d4a887"/><text x="-46" y="-34">PARQUET</text><path d="M-45 -13H39 M-45 0H39 M-45 13H39 M-45 26H39" stroke="#ad9177" stroke-width="4"/><text x="-46" y="54">warm / 01</text></g>
<g id="vessel-front" opacity="0"><path d="M207 344 C224 379 416 379 433 344 L412 434 C393 467 247 467 228 434Z" fill="url(#vessel)" stroke="#8db59a" stroke-width="2"/><text x="320" y="407" text-anchor="middle">S3 BUCKET</text><text class="record-message" x="320" y="429" text-anchor="middle">2 Parquet files</text></g>
<g id="result-frame" opacity="0"><rect x="54" y="128" width="532" height="236" rx="13" fill="#101d1c" stroke="#53806e"/><text x="80" y="165">QUERY RESULTS</text><text x="80" y="206" fill="#adeac2">WHERE level = 'ERROR'</text><path d="M55 225H585" stroke="#3c524c"/></g>
<g class="log-record" data-x="42" data-y="74" data-level="ERROR" transform="translate(42 74)"><rect width="268" height="47" rx="7" fill="#162423" stroke="#4d6860"/><rect x="0" y="10" width="3" height="27" rx="1" fill="#f0bd92"/><text x="12" y="19" fill="#f0bd92">ERROR</text><text x="76" y="19">checkout</text><text class="record-message" x="12" y="36">Payment timeout</text></g>
<g class="log-record" data-x="320" data-y="132" data-level="INFO" transform="translate(320 132)"><rect width="268" height="47" rx="7" fill="#162423" stroke="#4d6860"/><rect x="0" y="10" width="3" height="27" rx="1" fill="#a5edc6"/><text x="12" y="19" fill="#a5edc6">INFO</text><text x="76" y="19">gateway</text><text class="record-message" x="12" y="36">Request received</text></g>
<g class="log-record" data-x="86" data-y="209" data-level="INFO" transform="translate(86 209)"><rect width="268" height="47" rx="7" fill="#162423" stroke="#4d6860"/><rect x="0" y="10" width="3" height="27" rx="1" fill="#a5edc6"/><text x="12" y="19" fill="#a5edc6">INFO</text><text x="76" y="19">worker</text><text class="record-message" x="12" y="36">Job processed</text></g>
<g class="log-record" data-x="315" data-y="283" data-level="ERROR" transform="translate(315 283)"><rect width="268" height="47" rx="7" fill="#162423" stroke="#4d6860"/><rect x="0" y="10" width="3" height="27" rx="1" fill="#f0bd92"/><text x="12" y="19" fill="#f0bd92">ERROR</text><text x="76" y="19">checkout</text><text class="record-message" x="12" y="36">Auth expired</text></g>
<g class="log-record" data-x="54" data-y="363" data-level="WARN" transform="translate(54 363)"><rect width="268" height="47" rx="7" fill="#162423" stroke="#4d6860"/><rect x="0" y="10" width="3" height="27" rx="1" fill="#a5edc6"/><text x="12" y="19" fill="#a5edc6">WARN</text><text x="76" y="19">gateway</text><text class="record-message" x="12" y="36">Retry scheduled</text></g>
<g class="log-record" data-x="300" data-y="416" data-level="INFO" transform="translate(300 416)"><rect width="268" height="47" rx="7" fill="#162423" stroke="#4d6860"/><rect x="0" y="10" width="3" height="27" rx="1" fill="#a5edc6"/><text x="12" y="19" fill="#a5edc6">INFO</text><text x="76" y="19">worker</text><text class="record-message" x="12" y="36">Batch committed</text></g>
</svg>
</div>
<div class="chapters" markdown>
<div class="chapter" markdown>
<p class="release"><i></i> Verdigris <span>Open-source log engine</span></p>

# Your logs,<br>from the source.

A payment times out. A worker finishes its job. Follow these events from your services into S3, then find the checkout errors with SQL.

[Try it locally →](getting-started.md#evaluate-locally){ .primary }
[Follow the logs ↓](#batch){ .secondary }

</div>
<div class="chapter" id="batch" markdown>

## Many events.<br>One batch at a time.

Verdigris groups incoming events by storage tier and writes compressed Parquet files. Here, checkout errors collect in the hot tier.

</div>
<div class="chapter" markdown>

## Into your bucket.

The writer puts the files in S3 and updates the manifest. Your bucket holds both the log data and the metadata the query planner reads.

</div>
<div class="chapter" markdown>

## Back as rows.

Filter for errors and DataFusion reads the selected files. The two checkout failures from the start appear together in the results.

[Try the query example ↓](#explore){ .secondary }

</div>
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
