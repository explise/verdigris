---
title: Verdigris
template: product.html
description: Query logs in your own S3 bucket. Store events as Parquet, query them with SQL, and see what a scan will read before you run it.
---

<section class="hero">
<div>
<h1>Query the logs<br>in your <em>own bucket.</em></h1>
<p>Verdigris is an open-source log engine for S3. Store events as Parquet, query them with SQL, and see what a scan will read before you run it.</p>
<div class="actions"><a class="button" href="#quickstart">Run locally</a><a href="#engine">Explore the engine ↓</a></div>
</div>
<figure class="signal-art">
  <div class="footsteps" role="img" aria-label="Sage INFO and amber WARN footprints continue along the main trail. Muted red ERROR footprints branch away.">
    <i class="footprint info right" style="--x:4.8%;--y:52.6%;--turn:82deg;--ink-strength:0.57"></i>
    <i class="footprint info left" style="--x:13.3%;--y:58.2%;--turn:88deg;--ink-strength:0.66"></i>
    <i class="footprint info right" style="--x:20.3%;--y:54.0%;--turn:90deg;--ink-strength:0.63"></i>
    <i class="footprint warn left" style="--x:28.0%;--y:58.7%;--turn:87deg;--ink-strength:0.51"></i>
    <i class="footprint info right" style="--x:36.9%;--y:53.3%;--turn:82deg;--ink-strength:0.47"></i>
    <i class="footprint info left" style="--x:44.5%;--y:56.5%;--turn:76deg;--ink-strength:0.57"></i>
    <i class="footprint info right" style="--x:51.6%;--y:49.8%;--turn:74deg;--ink-strength:0.66"></i>
    <i class="footprint info left" style="--x:60.1%;--y:52.1%;--turn:77deg;--ink-strength:0.63"></i>
    <i class="footprint info right" style="--x:68.6%;--y:44.8%;--turn:83deg;--ink-strength:0.52"></i>
    <i class="footprint info left" style="--x:75.6%;--y:47.2%;--turn:88deg;--ink-strength:0.47"></i>
    <i class="footprint warn right" style="--x:83.3%;--y:40.7%;--turn:90deg;--ink-strength:0.56"></i>
    <i class="footprint info left" style="--x:92.2%;--y:44.2%;--turn:87deg;--ink-strength:0.66"></i>
    <i class="footprint info right" style="--x:6.5%;--y:64.8%;--turn:89deg;--ink-strength:0.73"></i>
    <i class="footprint warn left" style="--x:14.1%;--y:70.1%;--turn:90deg;--ink-strength:0.72"></i>
    <i class="footprint info right" style="--x:21.2%;--y:65.4%;--turn:86deg;--ink-strength:0.61"></i>
    <i class="footprint info left" style="--x:29.7%;--y:69.4%;--turn:80deg;--ink-strength:0.55"></i>
    <i class="footprint info right" style="--x:38.1%;--y:63.3%;--turn:75deg;--ink-strength:0.62"></i>
    <i class="footprint info left" style="--x:45.1%;--y:66.0%;--turn:74deg;--ink-strength:0.73"></i>
    <i class="footprint info right" style="--x:52.9%;--y:58.9%;--turn:78deg;--ink-strength:0.72"></i>
    <i class="footprint info left" style="--x:61.8%;--y:61.1%;--turn:84deg;--ink-strength:0.61"></i>
    <i class="footprint warn right" style="--x:69.3%;--y:54.0%;--turn:89deg;--ink-strength:0.55"></i>
    <i class="footprint info left" style="--x:76.5%;--y:56.9%;--turn:90deg;--ink-strength:0.61"></i>
    <i class="footprint info right" style="--x:85.0%;--y:51.0%;--turn:85deg;--ink-strength:0.73"></i>
    <i class="footprint info left" style="--x:93.4%;--y:55.2%;--turn:79deg;--ink-strength:0.73"></i>
    <i class="footprint info right" style="--x:7.6%;--y:76.7%;--turn:89deg;--ink-strength:0.81"></i>
    <i class="footprint info left" style="--x:14.6%;--y:81.5%;--turn:85deg;--ink-strength:0.71"></i>
    <i class="footprint info right" style="--x:22.5%;--y:76.2%;--turn:78deg;--ink-strength:0.62"></i>
    <i class="footprint info left" style="--x:31.3%;--y:79.5%;--turn:74deg;--ink-strength:0.67"></i>
    <i class="footprint info right" style="--x:38.8%;--y:72.9%;--turn:75deg;--ink-strength:0.79"></i>
    <i class="footprint warn left" style="--x:46.0%;--y:75.2%;--turn:80deg;--ink-strength:0.81"></i>
    <i class="footprint warn right" style="--x:54.6%;--y:67.9%;--turn:86deg;--ink-strength:0.71"></i>
    <i class="footprint info left" style="--x:62.9%;--y:70.3%;--turn:90deg;--ink-strength:0.62"></i>
    <i class="footprint info right" style="--x:69.9%;--y:63.6%;--turn:89deg;--ink-strength:0.67"></i>
    <i class="footprint info left" style="--x:77.8%;--y:67.1%;--turn:84deg;--ink-strength:0.78"></i>
    <i class="footprint info right" style="--x:86.6%;--y:61.8%;--turn:78deg;--ink-strength:0.81"></i>
    <i class="footprint info left" style="--x:94.1%;--y:66.7%;--turn:74deg;--ink-strength:0.72"></i>
    <i class="footprint info right" style="--x:8.3%;--y:88.2%;--turn:83deg;--ink-strength:0.81"></i>
    <i class="footprint info left" style="--x:15.6%;--y:92.3%;--turn:77deg;--ink-strength:0.71"></i>
    <i class="footprint info right" style="--x:24.2%;--y:86.3%;--turn:74deg;--ink-strength:0.72"></i>
    <i class="footprint info left" style="--x:32.5%;--y:89.1%;--turn:76deg;--ink-strength:0.84"></i>
    <i class="footprint warn right" style="--x:39.4%;--y:82.0%;--turn:81deg;--ink-strength:0.89"></i>
    <i class="footprint info left" style="--x:47.4%;--y:84.2%;--turn:87deg;--ink-strength:0.81"></i>
    <i class="footprint info right" style="--x:56.2%;--y:77.1%;--turn:90deg;--ink-strength:0.71"></i>
    <i class="footprint info left" style="--x:63.6%;--y:79.8%;--turn:88deg;--ink-strength:0.72"></i>
    <i class="footprint info right" style="--x:70.9%;--y:73.8%;--turn:82deg;--ink-strength:0.84"></i>
    <i class="footprint info left" style="--x:79.6%;--y:77.9%;--turn:76deg;--ink-strength:0.89"></i>
    <i class="footprint info right" style="--x:87.8%;--y:73.3%;--turn:74deg;--ink-strength:0.82"></i>
    <i class="footprint warn left" style="--x:94.7%;--y:78.6%;--turn:76deg;--ink-strength:0.71"></i>
    <i class="footprint error right" style="--x:13.0%;--y:72.0%;--turn:83deg;--ink-strength:0.85"></i>
    <i class="footprint error left" style="--x:21.0%;--y:68.0%;--turn:78deg;--ink-strength:0.92"></i>
    <i class="footprint error right" style="--x:28.0%;--y:69.0%;--turn:75deg;--ink-strength:0.95"></i>
    <i class="footprint error left" style="--x:36.0%;--y:62.0%;--turn:60deg;--ink-strength:0.92"></i>
    <i class="footprint error right" style="--x:42.0%;--y:55.0%;--turn:46deg;--ink-strength:0.84"></i>
    <i class="footprint error left" style="--x:47.0%;--y:46.0%;--turn:48deg;--ink-strength:0.77"></i>
    <i class="footprint error right" style="--x:54.0%;--y:42.0%;--turn:57deg;--ink-strength:0.75"></i>
    <i class="footprint error left" style="--x:61.0%;--y:34.0%;--turn:61deg;--ink-strength:0.79"></i>
    <i class="footprint error right" style="--x:69.0%;--y:29.0%;--turn:63deg;--ink-strength:0.86"></i>
    <i class="footprint error left" style="--x:76.0%;--y:22.0%;--turn:67deg;--ink-strength:0.93"></i>
    <i class="footprint error right" style="--x:84.0%;--y:20.0%;--turn:71deg;--ink-strength:0.95"></i>
    <i class="footprint error left" style="--x:92.0%;--y:15.0%;--turn:73deg;--ink-strength:0.91"></i>
  </div>
  <figcaption>
    <ul class="severity-key" aria-label="Log levels">
      <li class="info">INFO</li><li class="warn">WARN</li><li class="error">ERROR</li>
    </ul>
    <a href="#engine" class="find-error"><span>14:07:02</span> checkout · payment timeout <span aria-hidden="true">↗</span></a>
  </figcaption>
</figure>
</section>
<div class="specs"><span>Storage <strong>Apache Parquet</strong></span><span>Query engine <strong>Apache DataFusion</strong></span><span>License <strong>Apache 2.0</strong></span></div>

<section id="engine">
<div class="ownership-heading">
  <div>
    <h2>Your data stays yours.</h2>
    <p class="ownership-intro">Run Verdigris in your own environment and keep the Parquet files in your S3 bucket. You decide who can access the data and how long you retain it.</p>
    <a href="ARCHITECTURE/">Architecture reference ↗</a>
  </div>

</div>
<div class="engine">
<div class="controls" role="group" aria-label="Choose an engine stage" hidden>
  <button type="button" aria-controls="ingest-figure" aria-pressed="true" data-stage="ingest"><span>01</span> Ingest events</button>
  <button type="button" aria-controls="store-figure" aria-pressed="false" data-stage="store"><span>02</span> Write Parquet to S3</button>
  <button type="button" aria-controls="query-figure" aria-pressed="false" data-stage="query"><span>03</span> Query in place</button>
</div>
<div class="engine-figures">
  <figure class="engine-figure" id="ingest-figure">
    <div class="figure-canvas">
      <div class="figure-label">Your deployment</div>
      <div class="ingest-diagram">
        <ul class="collector-stack" aria-label="Sample log sources">
          <li><span class="event-dot"></span> API gateway</li>
          <li><span class="event-dot event-dot--error"></span> Checkout</li>
          <li><span class="event-dot event-dot--warn"></span> Worker</li>
        </ul>
        <div class="join-lines" aria-hidden="true"><i></i><i></i><i></i></div>
        <div class="diagram-node ingest-node">
          <img src="assets/logo.svg" width="38" height="38" alt="">
          <strong>Verdigris ingest</strong>
          <small>HTTP / OTLP</small>
        </div>
      </div>
    </div>
    <figcaption><strong>Collect in your environment.</strong> Your collectors send events to the Verdigris instance you run.</figcaption>
  </figure>
  <figure class="engine-figure" id="store-figure">
    <div class="figure-canvas">
      <div class="figure-label">Your deployment</div>
      <div class="store-diagram">
        <div class="diagram-node writer-node"><strong>Ingest writer</strong><small>Encode + commit</small></div>
        <span class="diagram-arrow" aria-hidden="true">→</span>
        <div class="diagram-node bucket-node">
          <div class="bucket-title"><strong>Your S3 bucket</strong><small>s3://example-logs/</small></div>
          <ul aria-label="Illustrative objects">
            <li><i aria-hidden="true"></i><code>hot/checkout.parquet</code></li>
            <li><i aria-hidden="true"></i><code>warm/gateway.parquet</code></li>
            <li><i aria-hidden="true"></i><code>Manifest</code></li>
          </ul>
        </div>
      </div>
    </div>
    <figcaption><strong>Keep the files in your bucket.</strong> Your S3 policies govern access and retention for Parquet and its manifest.</figcaption>
  </figure>
  <figure class="engine-figure" id="query-figure">
    <div class="figure-canvas">
      <div class="figure-label">Your deployment</div>
      <ol class="query-route" aria-label="Query path">
        <li>Your S3 bucket</li><li>Verdigris query</li><li>Your client</li>
      </ol>
      <div class="diagram-node result-node">
        <pre><code>SELECT ts, message FROM logs
WHERE level = 'ERROR'</code></pre>
        <table aria-label="Example checkout results">
          <thead><tr><th scope="col">Time (UTC)</th><th scope="col">Message</th></tr></thead>
          <tbody><tr><td>14:07:02</td><td>payment timeout</td></tr><tr><td>14:07:05</td><td>payment expired</td></tr></tbody>
        </table>
      </div>
    </div>
    <figcaption><strong>Query files in place.</strong> Verdigris reads the selected Parquet files and sends the matching rows to your client.</figcaption>
  </figure>
</div>
</div>
</section>
<section class="benchmarks" aria-labelledby="benchmark-title">
  <div class="section-head">
    <h2 id="benchmark-title">Ingest and storage, measured</h2>
    <a href="https://github.com/explise/verdigris/blob/main/bench/compare/logs/README.md">Query benchmarks ↗</a>
  </div>
  <p>Recorded on four CPUs with Verdigris and disk-backed MinIO. The ingest and storage figures come from separate tests on synthetic logs.</p>
  <dl class="benchmark-metrics">
    <div>
      <dt>Ingest over 2 minutes</dt>
      <dd>40,000 <span>rows/s</span></dd>
      <p>All 4.8M rows acknowledged in the test window and recovered after restart. <a href="https://github.com/explise/verdigris/issues/21#issuecomment-7263286600">Run evidence ↗</a></p>
    </div>
    <div>
      <dt>Ingest over 10 minutes</dt>
      <dd>29,883 <span>rows/s</span></dd>
      <p>Durably acknowledged in-window with compaction running. <a href="https://github.com/explise/verdigris/blob/main/bench/results/issue21/compaction-window/README.md">Run evidence ↗</a></p>
    </div>
    <div>
      <dt>Bucket data for 20M logs</dt>
      <dd>~368 <span>MB</span></dd>
      <p>Total retained on disk ranged from 376 MB to 2.28 GB across three trials, including MinIO’s deletion backlog. <a href="https://github.com/explise/verdigris/blob/main/bench/results/issue63/matched-20m/README.md">Run evidence ↗</a></p>
    </div>
  </dl>
</section>
<section class="start" id="quickstart">
<div class="section-head"><h2>Start with local logs</h2><a href="getting-started/#evaluate-locally">Full quickstart ↗</a></div>
<p>Run these from a clone of the repository. The local example uses filesystem storage.</p>
<div class="terminal"><div>Start the server</div><pre><code>cargo run -p vdg --features serve -- serve --table logs</code></pre><div>In a second terminal, stream sample events</div><pre><code>cargo run -p vdg -- ingest --table logs --follow</code></pre></div>
<p><a href="querying/">Read the querying guide ↗</a></p>
</section>
