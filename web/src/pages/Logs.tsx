import { createEffect, createMemo, createResource, createSignal, For, onCleanup, onMount, Show, type ParentProps } from "solid-js";
import { createVirtualizer } from "@tanstack/solid-virtual";
import { A, useParams } from "@solidjs/router";
import { Icon } from "@/ui/Icon";
import { useApi } from "@/store";
import { isSqlTable, type Api } from "@/lib/api";
import { ERRORS_BY_SERVICE } from "@/lib/types";
import type { EstimateResult, LogRow, TierId } from "@/lib/types";
import { fmtBytes, usd } from "@/lib/format";
import "@/ui/logs.css";
import "@/ui/inspector.css";

const RECENT = "| last 1h";
const PRESETS = [
  { label: "Errors by service · SQL", sql: ERRORS_BY_SERVICE },
  { label: "Last hour", sql: RECENT },
  { label: "Warnings", sql: "level:warn | last 1h" },
  { label: "Authentication", sql: "service:auth | last 1h" },
  { label: "Errors", sql: "level:error | last 1h" },
];
const TIERS: { id: TierId; label: string }[] = [
  { id: "hot", label: "Hot" }, { id: "warm", label: "Warm" }, { id: "cold", label: "Cold" },
];

// Arrow count and timestamp columns can be 64-bit integers. Keep all digits
// when copying or exporting them to JSON.
function toJson(value: unknown, indent?: number) {
  return JSON.stringify(value, (_, v) => typeof v === "bigint" ? String(v) : v, indent);
}

function displayCell(value: unknown) {
  if (value == null) return "NULL";
  return typeof value === "object" ? toJson(value) : String(value);
}

function scanSize(estimate: EstimateResult) {
  return fmtBytes(estimate.scanBytes == null ? estimate.scanGB : estimate.scanBytes / 1024 ** 3);
}

function retrievalCost(cost: number) {
  return cost > 0 && cost < 0.01 ? "< $0.01" : usd(cost);
}

function ScanEstimate(props: {
  quote?: EstimateResult;
  failed: boolean;
  pendingText: string;
  retry: () => void;
}) {
  return (
    <Show when={props.quote} fallback={
      <Show when={props.failed} fallback={<p>{props.pendingText}</p>}>
        <p>Estimate unavailable.</p>
        <button type="button" class="btn sm" onClick={() => props.retry()}>Retry estimate</button>
      </Show>
    }>{(current) => (
      <>
        <dl class="logs-quote-numbers">
          <div><dt>Data to scan</dt><dd>{scanSize(current())}</dd></div>
          <div><dt>Retrieval cost</dt><dd>{retrievalCost(current().costUsd)}</dd></div>
        </dl>
      </>
    )}</Show>
  );
}

function LogDialog(props: ParentProps<{ title: string; dismiss: () => void }>) {
  let dialog!: HTMLDialogElement;
  onMount(() => dialog.showModal());
  onCleanup(() => dialog.close());
  return (
    <dialog ref={dialog} class="log-dialog" aria-labelledby="log-dialog-title"
      onCancel={(event) => { event.preventDefault(); props.dismiss(); }}>
      <h2 id="log-dialog-title">{props.title}</h2>
      {props.children}
    </dialog>
  );
}

function LogInspector(props: { row: LogRow; dismiss: () => void; focusService: () => void }) {
  let closeButton!: HTMLButtonElement;
  const [copyStatus, setCopyStatus] = createSignal("");
  onMount(() => closeButton.focus());
  const copy = async () => {
    try {
      await navigator.clipboard.writeText(toJson(props.row, 2));
      setCopyStatus("Copied");
    } catch {
      setCopyStatus("Couldn’t copy");
    }
  };

  return (
    <aside class="logs-inspector" aria-labelledby="log-inspector-title"
      onKeyDown={(event) => { if (event.key === "Escape") props.dismiss(); }}>
      <header>
        <h3 id="log-inspector-title">Log details</h3>
        <button type="button" class="btn sm ghost" ref={closeButton} onClick={props.dismiss}>Close</button>
      </header>
      <div class="logs-inspector-content">
        <p class="logs-inspector-message">{props.row.message ?? "No message"}</p>
        <dl class="logs-inspector-fields">
          <div><dt>Timestamp</dt><dd>{props.row.ts || "—"}</dd></div>
          <div><dt>Level</dt><dd>{props.row.level ?? "—"}</dd></div>
          <div><dt>Service</dt><dd>{props.row.service ?? "—"}</dd></div>
          <Show when={props.row.trace_id}><div><dt>Trace ID</dt><dd>{props.row.trace_id}</dd></div></Show>
        </dl>
        <Show when={Object.keys(props.row.attrs ?? {}).length}>
          <h3>Attributes</h3>
          <dl class="logs-inspector-fields">
            <For each={Object.entries(props.row.attrs ?? {})}>{([key, value]) =>
              <div><dt>{key}</dt><dd>{typeof value === "string" ? value : toJson(value)}</dd></div>}
            </For>
          </dl>
        </Show>
        <details class="logs-inspector-json">
          <summary>Raw event</summary>
          <pre>{toJson(props.row, 2)}</pre>
        </details>
      </div>
      <footer>
        <button type="button" class="btn sm" onClick={copy}>Copy JSON</button>
        <span role="status">{copyStatus()}</span>
        <Show when={props.row.service}><button class="btn sm" onClick={props.focusService}>Filter service</button></Show>
      </footer>
    </aside>
  );
}

export default function Logs() {
  const api = useApi();
  // Remount on workspace changes so a prior cold query or quote cannot carry over.
  return <Show when={api()} keyed>{(scopedApi) => <LogsExplorer api={scopedApi} />}</Show>;
}

function LogsExplorer(props: { api: Api }) {
  const params = useParams();
  const [examples, setExamples] = createSignal(false);
  const [service, setService] = createSignal("");
  const [level, setLevel] = createSignal("");
  const [needle, setNeedle] = createSignal("");
  const [hover, setHover] = createSignal<number>();
  let input!: HTMLTextAreaElement;
  const [sql, setSql] = createSignal(RECENT);
  const [tiers, setTiers] = createSignal<TierId[]>(["hot", "warm"]);
  const [gate, setGate] = createSignal(true);
  const [confirm, setConfirm] = createSignal(false);
  const [selected, setSelected] = createSignal<LogRow>();
  let selectedButton: HTMLButtonElement | undefined;
  const dismissSelected = () => {
    setSelected(undefined);
    if (selectedButton?.isConnected) selectedButton.focus();
    else scrollEl.focus();
  };

  const draft = createMemo(() => ({ sql: sql().trim(), tiers: tiers() }));
  const [submitted, setSubmitted] = createSignal(draft());
  const [query] = createResource(submitted, (request) => props.api.queryLogs(request));

  // Only approved submissions can fetch activity. Arbitrary SQL projections
  // have no corresponding event histogram. Keep chart failures local.
  const activityRequest = () => isSqlTable(submitted().sql) ? false : submitted();
  const [activity, { refetch: retryActivity }] = createResource(
    activityRequest,
    request => props.api.queryActivity(request),
  );

  // Preview the draft without reading the catalog on every keystroke.
  const [quotedDraft, setQuotedDraft] = createSignal(draft());
  createEffect(() => {
    const request = draft();
    if (request === quotedDraft()) return;
    const timer = setTimeout(() => setQuotedDraft(request), 350);
    onCleanup(() => clearTimeout(timer));
  });
  const [estimate, { refetch: retryEstimate }] = createResource(
    () => quotedDraft().sql ? quotedDraft() : false,
    (request) => props.api.estimate(request),
  );
  const quote = () => quotedDraft() === draft() && estimate.state === "ready" ? estimate() : undefined;
  const estimateFailed = () => quotedDraft() === draft() && estimate.state === "errored";
  const pendingEdits = () => draft().sql !== submitted().sql || draft().tiers.join() !== submitted().tiers.join();

  let scrollEl!: HTMLDivElement;
  const result = () => query.state === "ready" ? query() : undefined;
  const allRows = createMemo(() => {
    const data = result();
    return data?.kind === "events" ? data.rows : [];
  });
  const tableRows = createMemo(() => {
    const data = result();
    return data?.kind === "table" ? data.rows : undefined;
  });
  const columns = createMemo(() => Object.keys(tableRows()?.[0] ?? {}));
  const services = createMemo(() => [...new Set(allRows().map(row => row.service).filter(Boolean))].sort());
  const rows = createMemo(() => {
    const text = needle().trim().toLowerCase();
    const svc = service(), lvl = level();
    return allRows().filter(row =>
      (!svc || svc === row.service) && (!lvl || lvl === row.level) &&
      (!text || row.message?.toLowerCase().includes(text) || row.trace_id?.toLowerCase().includes(text)));
  });
  const count = () => tableRows()?.length ?? rows().length;
  const filter = (svc: string, lvl: string, text = needle()) => {
    scrollEl.scrollTop = 0;
    setSelected(undefined);
    setService(svc);
    setLevel(lvl);
    setNeedle(text);
  };
  const download = () => {
    const url = URL.createObjectURL(new Blob([toJson(tableRows() ?? rows(), 2)], { type: "application/json" }));
    const link = document.createElement("a");
    link.href = url;
    link.download = "verdigris-logs.json";
    link.click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  };
  const histogram = () => activityRequest() && activity.state === "ready" ? activity()?.histogram ?? [] : [];
  const maxBucket = createMemo(() => {
    const max = histogram().reduce((n, bin) => Math.max(n, bin.total), 1);
    return Math.ceil(max / 4) * 4;
  });
  const tick = new Intl.NumberFormat(undefined, { notation: "compact" });
  const counts = createMemo(() => histogram().reduce((a, b) => ({total: a.total + b.total, errors: a.errors + b.errors}), {total: 0, errors: 0}));
  const selectedBin = () => histogram()[hover() ?? 0];
  const activeBin = () => hover() == null ? counts() : selectedBin();
  const interval = () => `Interval ${(hover() ?? 0) + 1} of ${histogram().length}`;
  const compact = matchMedia("(max-width: 600px)");
  const remeasure = () => virtualizer.measure();
  compact.addEventListener("change", remeasure);
  onCleanup(() => compact.removeEventListener("change", remeasure));
  const virtualizer = createVirtualizer({
    get count() { return count(); },
    getScrollElement: () => scrollEl,
    estimateSize: () => compact.matches && !tableRows() ? 64 : 39,
    overscan: 14,
  });

  createEffect(() => { tableRows(); virtualizer.measure(); });

  const toggleTier = (tier: TierId) => setTiers((current) => (
    current.includes(tier) ? current.filter((id) => id !== tier) : [...current, tier]
  ));

  const execute = () => {
    filter("", "", "");
    scrollEl.scrollLeft = 0;
    setConfirm(false);
    setHover(undefined);
    setSubmitted({ ...draft() });
  };

  const run = () => {
    if (!draft().sql || query.loading) return;
    if (gate() && tiers().includes("cold")) {
      setConfirm(true);
      return;
    }
    execute();
  };

  return (
    <div class="logs-explorer">
      <header class="view-head">
        <h1>Log explorer</h1>
        <div class="actions">
          <button class="btn" onClick={() => setExamples(true)}><Icon name="book"/>Examples</button>
          <A class="btn" href={`/${params.org}/${params.env}/tail`}><Icon name="tail"/>Live tail</A>
        </div>
      </header>
      <Show when={examples()}>
        <LogDialog title="Query examples" dismiss={() => setExamples(false)}>
          <p>Choose a query to edit. Enter runs it and Shift + Enter adds a line.</p>
          <For each={PRESETS}>{preset =>
            <button class="example" onClick={() => { setSql(preset.sql); setExamples(false); input.focus(); }}>
              {preset.label}<code>{preset.sql}</code>
            </button>}
          </For>
          <div class="logs-dialog-actions"><button class="btn" onClick={() => setExamples(false)}>Close</button></div>
        </LogDialog>
      </Show>
      <section class="logs-workbench" aria-label="Query and scan estimate">
        <form onSubmit={(event) => { event.preventDefault(); run(); }}>
          <div class="logs-input-row">
            <Icon name="terminal" size={19}/>
            <textarea id="log-query" ref={input} aria-label="SQL or log search" value={sql()} spellcheck={false}
              rows={1} autocomplete="off" autocapitalize="off" placeholder="Enter SQL or a log filter…"
              onInput={event => setSql(event.currentTarget.value)}
              onKeyDown={event => {
                if (event.key === "Enter" && !event.shiftKey && !event.isComposing) {
                  event.preventDefault();
                  run();
                }
              }} />
            <button class="btn primary logs-run" type="submit" disabled={!draft().sql || query.loading}>
              <Icon name="play" size={14}/>{query.loading ? "Running…" : "Run query"}
            </button>
          </div>
          <div class="logs-toolbar">
            <div class="logs-tier-list" role="group" aria-label="Storage tiers">
              <span>Search in</span>
              <For each={TIERS}>{(tier) => (
                <button type="button" class="logs-tier" data-tier={tier.id} aria-pressed={tiers().includes(tier.id)}
                  disabled={tiers().length === 1 && tiers().includes(tier.id)} onClick={() => toggleTier(tier.id)}>
                  <i/>{tier.label}<Show when={tiers().includes(tier.id)}><Icon name="check" size={13}/></Show>
                </button>
              )}</For>
            </div>
            <Show when={tiers().includes("cold")}>
              <label class="logs-gate"><input type="checkbox" checked={gate()} onChange={(e) => setGate(e.currentTarget.checked)} />Confirm cold queries</label>
            </Show>
            <div class="estimate" aria-live="polite">
              <Icon name="storage" size={14}/>
              <Show when={quote()} fallback={
                <ScanEstimate failed={estimateFailed()} retry={retryEstimate} pendingText={draft().sql ? "Estimating…" : "Enter a query for an estimate."}/>
              }>{q => <>Estimated scan <b>{scanSize(q())}</b><span>·</span><b>{retrievalCost(q().costUsd)}</b>
                <Show when={q().coldRestore}><span class="logs-pending">Restore may be required</span></Show></>}</Show>
            </div>
          </div>
        </form>
      </section>

      <section class="logs-results" aria-labelledby="logs-results-title" aria-busy={query.loading}>
        <Show when={activity.loading || activity.state === "errored"}>
          <div class="logs-activity hint" role="status">
            <Show when={!activity.loading} fallback="Loading event volume…">
              Event volume unavailable. <button class="btn sm" onClick={() => retryActivity()}>Retry chart</button>
            </Show>
          </div>
        </Show>
        <Show when={histogram().length > 0}>
          <figure class="logs-activity">
            <figcaption>
              <strong>Event volume</strong>
              <span class="volume-context">{hover() != null ? interval() : "Scanned files"}</span>
              <span class="legend-item"><i/>{activeBin().total.toLocaleString()} events</span>
              <span class="legend-item"><i/>{activeBin().errors.toLocaleString()} errors</span>
            </figcaption>
            <div class="logs-histogram">
              <div class="volume-scale" aria-hidden="true">
                <span>{tick.format(maxBucket())}</span><span>{tick.format(maxBucket()/2)}</span><span>0</span>
              </div>
              <input class="volume-scrub" type="range" aria-label="Inspect event volume by interval"
                min="1" max={histogram().length} value={(hover() ?? 0) + 1}
                aria-valuetext={`${interval()}, ${selectedBin().total} events, ${selectedBin().errors} errors`}
                onFocus={e => setHover(Number(e.currentTarget.value) - 1)}
                onInput={e => setHover(Number(e.currentTarget.value) - 1)}
                onPointerMove={e => {
                  if (e.pointerType !== "mouse" || e.buttons) return;
                  const fraction = e.offsetX / e.currentTarget.clientWidth;
                  setHover(Math.min(histogram().length - 1, Math.max(0, Math.floor(fraction * histogram().length))));
                }}
                onPointerLeave={e => { if (!e.currentTarget.matches(":focus-visible")) setHover(undefined); }}
                onBlur={() => setHover(undefined)} />
              <For each={histogram()}>{(bin,i) => (
                <div class="logs-bar" classList={{ highlighted: hover() === i() }} aria-hidden="true">
                  <div style={{ height: `${100 * bin.total / maxBucket()}%` }}>
                    <i style={{ height: `${bin.total ? 100 * bin.errors / bin.total : 0}%` }}/>
                  </div>
                </div>
              )}</For>
            </div>
            <div class="time-axis"><span>Oldest</span><span>Newest</span></div>
          </figure>
        </Show>
        <header class="logs-results-heading" classList={{ tabular: !!tableRows() }}>
          <h2 id="logs-results-title">{tableRows() ? "SQL results" : "Events"} <span aria-live="polite">{count().toLocaleString()}<Show when={count() < allRows().length}> of {allRows().length.toLocaleString()}</Show></span></h2>
          <div class="logs-result-meta" role="status">
            <Show when={result()}>
              <Show when={result()?.stats.files != null}><span>{result()?.stats.files?.toLocaleString()} files</span></Show>
              <Show when={result()?.stats.elapsedMs != null}><span>{result()?.stats.elapsedMs?.toLocaleString()} ms</span></Show>
              <Show when={result()?.stats.wire}><span class="wire">{result()?.stats.wire}</span></Show>
            </Show>
            <Show when={pendingEdits()}><span class="logs-pending">Run to apply edits</span></Show>
          </div>
          <div class="filters">
            <Show when={!tableRows()}>
            <label class="result-search">
              <Icon name="search" size={14}/>
              <input type="search" aria-label="Filter returned messages or trace IDs" placeholder="Filter results…"
                value={needle()} onInput={e => filter(service(), level(), e.currentTarget.value)} />
            </label>
            <select class="filter" aria-label="Filter returned events by level" value={level()} onChange={e => filter(service(), e.currentTarget.value)}>
              <option value="">All levels</option>
              <For each={["ERROR","WARN","INFO","DEBUG"]}>{l => <option>{l}</option>}</For>
            </select>
            <select class="filter" aria-label="Filter returned events by service" value={service()} onChange={e => filter(e.currentTarget.value, level())}>
              <option value="">All services</option>
              <For each={services()}>{name => <option>{name}</option>}</For>
            </select>
            </Show>
            <button class="btn sm" aria-label="Download filtered rows as JSON" title="Download filtered rows as JSON" disabled={!count()} onClick={download}><Icon name="download"/></button>
          </div>
        </header>

        <div class="logs-result-body" classList={{ "with-inspector": !!selected() }}>
          <Show when={selected()} keyed>{(row) => <LogInspector row={row} dismiss={dismissSelected}
            focusService={() => { filter(row.service, level()); scrollEl.focus(); }} />}</Show>
          <div class="logs-scroll" ref={scrollEl} tabindex="0" aria-label="Log results">
            <Show when={count() > 0} fallback={
              <div class="logs-result-state">
                <Show when={query.loading} fallback={
                  <Show when={query.state === "errored"} fallback={
                    <Show when={allRows().length} fallback={<><h3>{tableRows() ? "No rows returned" : "No logs found"}</h3><p>Try a wider time range, fewer filters, or another storage tier.</p></>}>
                      <h3>No events match these filters</h3><button class="btn sm" onClick={() => filter("", "", "")}>Clear filters</button>
                    </Show>
                  }>
                    <h3>Query failed</h3><p role="alert">{String(query.error?.message ?? query.error)}</p>
                  </Show>
                }>
                  <p role="status">Running query…</p>
                </Show>
              </div>
            }>
              <Show when={tableRows()}>{data =>
                <div class="sql-table" role="table" aria-label="SQL results" aria-rowcount={count() + 1}
                  style={{ "--columns": `repeat(${columns().length}, minmax(150px,1fr))`, "min-width": `${columns().length * 150}px` }}>
                  <div class="logs-columns" role="row" aria-rowindex={1}>
                    <For each={columns()}>{column => <div role="columnheader" title={column}>{column}</div>}</For>
                  </div>
                  <div role="rowgroup" class="logs-virtual" style={{ height: `${virtualizer.getTotalSize()}px` }}>
                    <For each={virtualizer.getVirtualItems()}>{item =>
                      <div class="logs-row" role="row" aria-rowindex={item.index + 2}
                        style={{ height: `${item.size}px`, transform: `translateY(${item.start}px)` }}>
                        <For each={columns()}>{column => {
                          const cell = () => displayCell(data()[item.index]?.[column]);
                          return <div role="cell" title={cell()}>{cell()}</div>;
                        }}</For>
                      </div>}
                    </For>
                  </div>
                </div>}
              </Show>
              <Show when={!tableRows()}>
              <div class="logs-table" role="table" aria-label="Returned logs" aria-rowcount={rows().length + 1}>
                <div class="logs-columns" role="row" aria-rowindex={1}>
                  <div role="columnheader">Timestamp</div><div role="columnheader">Level</div>
                  <div role="columnheader">Service</div><div role="columnheader">Message</div>
                </div>
                <div role="rowgroup" class="logs-virtual" style={{ height: `${virtualizer.getTotalSize()}px` }}>
                  <For each={virtualizer.getVirtualItems()}>{(item) => (
                    <Show when={rows()[item.index]}>{(row) => (
                      <div class="logs-row" role="row" aria-rowindex={item.index + 2}
                        data-level={row().level} classList={{ "is-selected": selected() === row() }} style={{ height: `${item.size}px`, transform: `translateY(${item.start}px)` }}>
                        <div role="cell" title={row().ts}>{row().ts?.match(/[T ](\d{2}:\d{2}:\d{2}(?:\.\d{1,3})?)/)?.[1] ?? (row().ts || "—")}</div>
                        <div role="cell" class="logs-level"><span class="level">{row().level ?? "—"}</span></div>
                        <div role="cell" class="logs-service" title={row().service}><i class="sw" data-color={(row().service?.charCodeAt(0) ?? 0) % 5}/>{row().service ?? "—"}</div>
                        <div role="cell">
                          <button type="button" class="logs-message" title={row().message} aria-expanded={selected() === row()}
                            onClick={(event) => { selectedButton = event.currentTarget; setSelected(row()); }}>
                            {row().message ?? "View row details"}
                          </button>
                        </div>
                      </div>
                    )}</Show>
                  )}</For>
                </div>
              </div>
              </Show>
            </Show>
          </div>
        </div>
      </section>

      <Show when={confirm()}>
        <LogDialog title="Run this cold-tier query?" dismiss={() => setConfirm(false)}>
          <p>Cold retrieval can incur charges. Archived files must be restored before they can be read.</p>
          <div aria-live="polite">
            <ScanEstimate quote={quote()} failed={estimateFailed()} retry={retryEstimate} pendingText="Calculating estimate…" />
          </div>
          <div class="logs-dialog-actions">
            <button type="button" class="btn" autofocus onClick={() => setConfirm(false)}>Cancel</button>
            <button type="button" class="btn primary" disabled={!quote()} onClick={execute}>Run cold query</button>
          </div>
        </LogDialog>
      </Show>

    </div>
  );
}
