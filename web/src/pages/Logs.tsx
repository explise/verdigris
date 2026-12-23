/* Logs — the flagship explore view.
   A VIRTUALIZED table (renders ~30 of N rows), a cost quote for the exact query
   before it runs, and the cold-scan confirm gate. */
import { createEffect, createMemo, createResource, createSignal, For, on, onCleanup, Show } from "solid-js";
import { createVirtualizer } from "@tanstack/solid-virtual";
import type { Api } from "@/lib/api";
import type { LogRow, TierId } from "@/lib/types";
import { TIER_ECON } from "@/lib/types";
import { Dialog, Tier } from "@/ui/primitives";
import { count, errorText, fmtBytes, splitTs, usd } from "@/lib/format";

const TIERS: TierId[] = ["hot", "warm", "cold"];
const ROW_H = 32;

/** Raw SQL can return any columns; the adapter adds empty `ts`/`attrs` keys. */
const isLog = (r: LogRow) => r.message !== undefined && r.level !== undefined;
const cells = (r: LogRow) =>
  Object.entries(r).filter(([k, v]) => !(k === "ts" && v === "") && k !== "attrs");
const show = (v: unknown) => (v === null || v === undefined ? "" : typeof v === "object" ? JSON.stringify(v) : String(v));

export default function Logs(props: { api: Api }) {
  const [sql, setSql] = createSignal("level!=debug | last 1h");
  const [tiers, setTiers] = createSignal<TierId[]>(["hot", "warm"]);
  const [gate, setGate] = createSignal(true);
  const [confirming, setConfirming] = createSignal(false);

  // `submitted` is the query that has actually been RUN. A fresh object each time
  // means Run always re-executes, even with unchanged text.
  const [submitted, setSubmitted] = createSignal({ sql: sql(), tiers: tiers() });
  const [query] = createResource(submitted, (q) => props.api.queryLogs(q));
  const [activity, { refetch: retryActivity }] = createResource(submitted, (q) => props.api.queryActivity(q));

  // The quote follows what is typed, after a pause, so it is known before Run.
  const [quoted, setQuoted] = createSignal(submitted());
  const [est] = createResource(quoted, (q) => props.api.estimate(q));
  createEffect(on([sql, tiers], ([s, t]) => {
    const timer = setTimeout(() => setQuoted({ sql: s, tiers: t }), 300);
    onCleanup(() => clearTimeout(timer));
  }, { defer: true }));
  const quote = () => (est.error || est.loading ? undefined : est());

  const execute = () => { setSelected(null); setSubmitted({ sql: sql(), tiers: tiers() }); };
  const run = () => {
    if (gate() && tiers().includes("cold")) {
      setQuoted({ sql: sql(), tiers: tiers() });
      setConfirming(true);
    } else execute();
  };
  const toggleTier = (id: TierId) => setTiers((cur) => (cur.includes(id) ? cur.filter((x) => x !== id) : TIERS.filter((t) => t === id || cur.includes(t))));

  // Reading a failed resource re-throws, so check `.error` first.
  const result = () => (query.error ? undefined : query.latest);
  const rows = createMemo<LogRow[]>(() => result()?.rows ?? []);
  const generic = createMemo(() => { const r = rows()[0]; return r && !isLog(r) ? cells(r).map(([k]) => k) : null; });
  const cols = () => (generic() ? `repeat(${generic()!.length}, minmax(140px, 1fr))` : undefined);

  let scroller!: HTMLDivElement;
  const virt = createVirtualizer({
    get count() { return rows().length; },
    getScrollElement: () => scroller,
    estimateSize: () => ROW_H,
    overscan: 14,
  });

  const [selected, setSelected] = createSignal<number | null>(null);
  const current = () => { const i = selected(); return i === null ? undefined : rows()[i]; };
  const onKey = (e: KeyboardEvent) => {
    if (e.key === "Escape") return setSelected(null);
    const step = e.key === "ArrowDown" ? 1 : e.key === "ArrowUp" ? -1 : 0;
    if (!step || !rows().length) return;
    e.preventDefault();
    const next = Math.max(0, Math.min(rows().length - 1, (selected() ?? -1) + step));
    setSelected(next);
    virt.scrollToIndex(next);
  };

  return (
    <div class="page fixed">
      <h1 class="sr-only">Logs</h1>
      <form class="query" onSubmit={(e) => { e.preventDefault(); run(); }}>
        <div class="query-line">
          <input class="input" aria-label="Search or SQL query" spellcheck={false} autocapitalize="off" autocomplete="off"
            placeholder="service:auth status>=500 | last 1h, or SELECT …"
            value={sql()} onInput={(e) => setSql(e.currentTarget.value)} />
          <button class="btn primary" type="submit" disabled={!tiers().length}>Run query</button>
        </div>
        <div class="query-options">
          <div class="tiers" role="group" aria-label="Storage tiers to search">
            <For each={TIERS}>{(id) => (
              <label class="check">
                <input type="checkbox" checked={tiers().includes(id)} onChange={() => toggleTier(id)} />
                <Tier id={id} />
              </label>
            )}</For>
          </div>
          <label class="check">
            <input type="checkbox" checked={gate()} onChange={(e) => setGate(e.currentTarget.checked)} />
            Confirm before cold scans
          </label>
          <span class="estimate" aria-live="polite">
            <Show when={tiers().length} fallback="Select at least one tier">
              <Show when={!est.error} fallback="Estimate unavailable for this query">
                <Show when={quote()} fallback="Estimating…">
                  {(q) => <>Will scan <b>{fmtBytes(q().scanGB)}</b> for about <b>{usd(q().costUsd)}</b></>}
                </Show>
              </Show>
            </Show>
          </span>
        </div>
        <Activity res={activity} retry={retryActivity} />
      </form>

      <div class="results">
        <Show when={!query.error} fallback={
          <div class="state" role="alert"><strong>The query failed</strong><p>{errorText(query.error)}</p></div>
        }>
          <Show when={rows().length || query.loading} fallback={
            <div class="state">
              <strong>No matching logs</strong>
              <p>Widen the time window, include another tier, or remove a filter. Filters look like <code>service:auth</code>, <code>status&gt;=500</code>, or a word from the message.</p>
            </div>
          }>
            <div class="log-scroll" ref={scroller} role="grid" aria-label="Query results" aria-rowcount={rows().length} aria-busy={query.loading}
              tabindex="0" aria-activedescendant={selected() === null ? undefined : `row-${selected()}`} onKeyDown={onKey}
              style={cols() ? { "--cols": cols() } : undefined}>
              <div style={cols() ? { "min-width": "max-content" } : undefined}>
                <div class="log-head" role="row">
                  <Show when={generic()} fallback={<>
                    <div role="columnheader">Time (UTC)</div><div role="columnheader">Level</div>
                    <div role="columnheader" class="s">Service</div><div role="columnheader">Message</div>
                  </>}>
                    {(names) => <For each={names()}>{(n) => <div role="columnheader">{n}</div>}</For>}
                  </Show>
                </div>
                <div style={{ height: `${virt.getTotalSize()}px`, position: "relative" }}>
                  <For each={virt.getVirtualItems()}>{(vi) => (
                    <Show when={rows()[vi.index]}>{(r) => (
                      <div class="log-row" role="row" id={`row-${vi.index}`} aria-rowindex={vi.index + 1} aria-selected={selected() === vi.index}
                        data-level={r().level} style={{ transform: `translateY(${vi.start}px)` }}
                        onClick={() => setSelected(selected() === vi.index ? null : vi.index)}>
                        <Show when={!generic()} fallback={<For each={generic()!}>{(k) => <div role="gridcell">{show((r() as unknown as Record<string, unknown>)[k])}</div>}</For>}>
                          <div role="gridcell" class="t"><span class="date">{splitTs(r().ts).date} </span>{splitTs(r().ts).time}<span class="ms">{splitTs(r().ts).ms}</span></div>
                          <div role="gridcell" class="l">{r().level}</div>
                          <div role="gridcell" class="s">{r().service}</div>
                          <div role="gridcell">{r().message}</div>
                        </Show>
                      </div>
                    )}</Show>
                  )}</For>
                </div>
              </div>
            </div>
            <Show when={current()}>{(r) => <Inspector row={r()} onClose={() => { setSelected(null); scroller.focus(); }} />}</Show>
          </Show>
        </Show>
      </div>

      <footer class="status-line" aria-live="polite">
        <Show when={!query.loading} fallback="Running query…">
          <Show when={result()?.stats} fallback="No results">
            {(s) => <>
              <span><b>{count(rows().length)}</b> rows returned</span>
              <span>Read {count(s().files)} {s().files === 1 ? "file" : "files"} in place in <b>{count(s().elapsedMs)} ms</b></span>
              <span>Engine: {s().engine}</span>
              <span>Transfer: {s().wire === "arrow" ? "Arrow" : "JSON"}</span>
            </>}
          </Show>
        </Show>
      </footer>

      <Dialog open={confirming()} title="This query reads cold storage" onClose={() => setConfirming(false)}>
        <p>Cold logs are in Glacier Flexible Retrieval. They have to be restored before they can be scanned, and AWS bills the restore by the GB.</p>
        <Show when={!est.error} fallback={<p class="tone-error">The estimate for this query is unavailable: {errorText(est.error)}</p>}>
          <dl class="facts">
            <div><dt>Data to scan</dt><dd>{quote() ? fmtBytes(quote()!.scanGB) : "Estimating…"}</dd></div>
            <div><dt>Retrieval cost</dt><dd>{quote() ? `About ${usd(quote()!.costUsd)}` : "Estimating…"}</dd></div>
            <div><dt>Restore wait</dt><dd>{quote()?.restoreMs ? `About ${(quote()!.restoreMs! / 3.6e6).toLocaleString("en-US", { maximumFractionDigits: 1 })} hours` : `${TIER_ECON.cold.latency.replace("h", " hours")}`} (Standard retrieval)</dd></div>
          </dl>
        </Show>
        <div class="dialog-actions">
          <button class="btn" onClick={() => setConfirming(false)}>Cancel</button>
          <button class="btn primary" disabled={est.loading} onClick={() => { setConfirming(false); execute(); }}>Restore and run</button>
        </div>
      </Dialog>
    </div>
  );
}

/** Event volume for the submitted query, errors at the base of each column. */
function Activity(props: { res: import("solid-js").Resource<import("@/lib/types").ActivityResult>; retry: () => void }) {
  const [hover, setHover] = createSignal<number | null>(null);
  const buckets = () => (props.res.error ? [] : props.res.latest?.histogram ?? []);
  const max = createMemo(() => Math.max(1, ...buckets().map((b) => b.total || 0)));
  const total = createMemo(() => buckets().reduce((a, b) => ({ total: a.total + (b.total || 0), errors: a.errors + (b.errors || 0) }), { total: 0, errors: 0 }));
  const shown = () => { const h = hover(); return (h !== null && buckets()[h]) || total(); };
  return (
    <div class="activity">
      <div class="columns" role="img" aria-label={`${count(total().total)} matching events, ${count(total().errors)} errors`} onMouseLeave={() => setHover(null)}>
        <For each={buckets()}>{(b, i) => (
          <div onMouseEnter={() => setHover(i())}>
            <i class="rest" style={{ height: `${((b.total - b.errors) / max()) * 100}%` }} />
            <i class="err" style={{ height: `${(b.errors / max()) * 100}%` }} />
          </div>
        )}</For>
      </div>
      <div class="chart-ends">
        <Show when={!props.res.error} fallback={<span>Event volume is unavailable. <button type="button" class="btn quiet" onClick={() => props.retry()}>Try again</button></span>}>
          <span>Oldest</span>
          <span>
            <Show when={!props.res.loading} fallback="Counting events…">
              {hover() === null ? "" : "In this interval: "}{count(shown().total)} events, <span class={shown().errors ? "tone-error" : ""}>{count(shown().errors)} errors</span>
            </Show>
          </span>
          <span>Newest</span>
        </Show>
      </div>
    </div>
  );
}

function Inspector(props: { row: LogRow; onClose: () => void }) {
  const [copied, setCopied] = createSignal(false);
  createEffect(on(() => props.row, () => setCopied(false)));
  const fields = () => cells(props.row).filter(([k, v]) => k !== "message" && k !== "attrs_json" && show(v) !== "");
  const copy = async () => {
    const { attrs_json: _raw, ...row } = props.row as LogRow & { attrs_json?: string };
    try { await navigator.clipboard.writeText(JSON.stringify(row, null, 2)); setCopied(true); } catch { /* clipboard blocked (plain http) */ }
  };
  return (
    <aside class="inspector" aria-label="Log details" onKeyDown={(e) => e.key === "Escape" && props.onClose()}>
      <header>
        <h2>Log details</h2>
        <div>
          <button class="btn quiet" onClick={copy}>{copied() ? "Copied" : "Copy JSON"}</button>
          <button class="btn quiet" onClick={() => props.onClose()}>Close</button>
        </div>
      </header>
      <Show when={props.row.message}><p class="message">{props.row.message}</p></Show>
      <dl class="facts">
        <For each={[...fields(), ...Object.entries(props.row.attrs ?? {})]}>{([k, v]) => <div><dt>{k}</dt><dd>{show(v)}</dd></div>}</For>
      </dl>
    </aside>
  );
}
