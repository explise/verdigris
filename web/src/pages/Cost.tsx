import { createResource, createSignal, For, Show } from "solid-js";
import { useApi, useConfig } from "@/store";
import { ViewHead } from "@/ui/primitives";
import { AreaSVG, HBars } from "@/charts";
import { fmtBytes, usd } from "@/lib/format";
import type { Cost as CostData } from "@/lib/types";
import "@/ui/cost.css";

const DAYS = [7, 30, 90];
const COLORS = ["var(--hot)", "var(--warm)", "var(--cold)", "var(--copper-soft)", "var(--error)"];

export default function Cost() {
  const api = useApi();
  const [days, setDays] = createSignal(30);
  const [cost, { refetch }] = createResource(
    () => ({ api: api(), days: days() }),
    async (request) => ({ data: await request.api.cost(request.days), days: request.days }),
  );

  return (
    <>
      <ViewHead title="Cost" sub="Storage projections and recent query costs"
        actions={<div class="seg cost-range" role="group" aria-label="Cost period">
          <For each={DAYS}>{(day) => (
            <button type="button" classList={{ on: days() === day }} aria-pressed={days() === day}
              onClick={() => setDays(day)}>{day} days</button>
          )}</For>
        </div>} />
      <div class="view-body cost-page" aria-busy={cost.loading}>
        <Show when={cost.state === "ready" && cost()} fallback={
          <div class="cost-state">
            <Show when={cost.error} fallback={<span role="status">Loading cost data…</span>}>
              <span role="alert">Couldn’t load cost data.</span>
              <button type="button" class="btn sm" onClick={() => refetch()}>Retry</button>
            </Show>
          </div>
        }>{(result) => <CostOverview data={result().data} days={result().days} />}</Show>
      </div>
    </>
  );
}

function CostOverview(props: { data: CostData; days: number }) {
  const spend = () => props.data.spendSeries ?? [];
  const datedSpend = () => props.data.spendDaysUtcMs?.map((ms, i) => ({
    name: new Date(ms).toISOString().slice(0, 10), value: spend()[i], label: usd(spend()[i]),
  })).reverse();
  const breakdown = () => props.data.breakdown;
  const queryRows = () => [...(props.data.expensiveQueries ?? [])].sort((a, b) => b.usd - a.usd);
  const chartMax = () => Math.max(4, ...spend());
  const demo = useConfig().useMocks;
  const retrieval = () => breakdown().find((item) => item.label.toLowerCase().includes("retrieval"))?.usd;
  const hosted = () => props.data.vsHosted;
  const comparison = () => {
    if (hosted().hosted <= 0) return "—";
    const difference = Math.round((1 - hosted().ours / hosted().hosted) * 100);
    if (!difference) return "Same cost";
    return `${Math.abs(difference)}% ${difference > 0 ? "less" : "more"}`;
  };

  return (
    <>
      <dl class="cost-summary">
        <div><dt>{demo ? "Month to date" : "Monthly storage"}</dt><dd>{usd(props.data.monthToDate)}</dd></div>
        <div><dt>{props.days}-day projection</dt><dd>{usd(props.data.projected)}</dd>
          <span>At the current monthly rate</span>
        </div>
        <div><dt>Archive retrieval</dt><dd>{retrieval() == null ? "—" : usd(retrieval()!)}</dd></div>
        <div><dt>Compared with hosted SaaS</dt>
          <dd>{comparison()}</dd>
          <span>Illustrative estimate</span>
        </div>
      </dl>

      <div class="cost-analysis">
        <section class="cost-panel" aria-labelledby="spend-heading">
          <header class="cost-panel-heading">
            <h2 id="spend-heading">Estimated daily spend</h2>
            <span>Last {props.days} days</span>
          </header>
          <Show when={datedSpend()} fallback={
            <Show when={spend().length > 1} fallback={<p class="cost-state">No daily spend history yet.</p>}>
              <div class="cost-trend">
                <div class="cost-axis" aria-hidden="true"><span>{usd(chartMax())}</span><span>$0</span></div>
                <div class="cost-plot" role="img" aria-label={`Daily spend over ${props.days} days, latest value ${usd(spend().at(-1) ?? 0)}`}>
                  <AreaSVG data={spend()} max={chartMax()} h={156} />
                </div>
                <div class="cost-axis-dates" aria-hidden="true"><span>Earliest</span><span>Latest</span></div>
              </div>
            </Show>
          }>{entries =>
            <Show when={entries().length} fallback={<p class="cost-state">No daily spend history yet.</p>}>
              <div class="cost-history" tabindex="0" aria-label="Daily estimates by UTC date">
                <HBars items={entries()}/>
              </div>
              <p class="hint cost-note">Storage and retrieval estimates by UTC date. Days without storage samples are omitted.</p>
            </Show>}
          </Show>
        </section>
        <section class="cost-panel" aria-labelledby="breakdown-heading">
          <header class="cost-panel-heading"><h2 id="breakdown-heading">Spend breakdown</h2><span>{demo ? "Month to date" : "Monthly storage"}</span></header>
          <dl class="cost-breakdown">
            <For each={breakdown()}>{(item, i) => (
              <div><dt><i aria-hidden="true" style={{ background: COLORS[i() % COLORS.length] }} />{item.label}</dt>
                <dd>{usd(item.usd)}</dd></div>
            )}</For>
          </dl>
        </section>
      </div>

      <section class="cost-panel cost-queries" aria-labelledby="cost-queries-heading">
        <header class="cost-panel-heading"><h2 id="cost-queries-heading">Recent large scans</h2><span>Sorted by retrieval cost</span></header>
        <Show when={queryRows().length} fallback={<p class="cost-state">No query cost history yet.</p>}>
          <div class="cost-table-scroll" tabindex="0" aria-label="Query cost history">
            <table class="tbl">
              <thead><tr><th>Query</th><th>Tier</th><th class="num">Scanned</th><th class="num">Cost</th><th>User</th><th>When</th></tr></thead>
              <tbody>
                <For each={queryRows()}>{(q) => (
                  <tr><td class="mono">{q.q}</td><td><span class={`badge ${q.tier}`}>{q.tier}</span></td>
                    <td class="num">{fmtBytes(q.scanGB)}</td><td class="num">{usd(q.usd)}</td>
                    <td class="muted">{q.user}</td><td class="muted">{q.when}</td></tr>
                )}</For>
              </tbody>
            </table>
          </div>
        </Show>
      </section>
    </>
  );
}
