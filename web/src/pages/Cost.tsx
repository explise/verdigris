import { createResource, createSignal, For, Show } from "solid-js";
import { useApi } from "@/store";
import { ViewHead, Card, CardHead, Stat } from "@/ui/primitives";
import { Donut, HBars, AreaSVG } from "@/charts";
import { fmtBytes, usd } from "@/lib/format";

// Fallback swatch colors (design tokens) for breakdown items the backend
// returns without a `color`. Picked by index so segments stay distinct.
const FALLBACK_COLORS = ["var(--hot)", "var(--warm)", "var(--cold)", "var(--copper)", "var(--error)"];

export default function Cost() {
  const api = useApi();
  // 7d/30d/90d projection horizon — re-fetches cost when changed.
  const [days, setDays] = createSignal(30);
  const [c] = createResource(() => ({ a: api(), d: days() }), ({ a, d }) => a.cost(d));
  const savings = () => Math.round((1 - c()!.vsHosted.ours / c()!.vsHosted.hosted) * 100);
  // breakdown may omit `color` on real data → fall back to a token per index.
  const breakdown = () => c()!.breakdown.map((b, i) => ({ ...b, color: b.color || FALLBACK_COLORS[i % FALLBACK_COLORS.length] }));
  // "Glacier retrieval" line may be absent → don't `!`-deref a missing find().
  const retrievalUsd = () => c()!.breakdown.find((b) => b.label.toLowerCase().includes("retrieval"))?.usd ?? 0;
  // `lastMonth` is a full-month figure; scale it to the selected window so the
  // delta compares like for like (a 7d projection vs a 30d bill is meaningless).
  const lastMonthWindow = () => c()!.lastMonth * days() / 30;
  const over = () => c()!.projected > lastMonthWindow();

  return (
    <>
      <ViewHead title="Cost" sub="Live spend across storage + compute"
        actions={<div class="seg">
          <For each={[7, 30, 90]}>{(d) => (
            <button class={days() === d ? "on" : ""} onClick={() => setDays(d)}>{d}d</button>
          )}</For>
        </div>} />
      <Show when={c()} fallback={<div class="empty">loading…</div>}>
        <div class="view-body">
          <div class="grid cols-4" style={{ "margin-bottom": "16px" }}>
            <Stat label="Month to date" value={usd(c()!.monthToDate)} delta={<span class="delta flat">across all tiers</span>} />
            <Stat label={`Projected (${days()}d)`} value={usd(c()!.projected)} delta={<span class={`delta ${over() ? "down" : "up"}`}>{over() ? "▲" : "▼"} vs {usd(lastMonthWindow())} same window last mo</span>} />
            <Stat label="Glacier retrieval" value={usd(retrievalUsd())} delta={<span class="delta flat">pay only when queried</span>} />
            <Stat label="vs hosted SaaS (est)" class="" value={<span style={{ color: "var(--copper-bright)" }}>{savings()}%</span>} delta={<span class="delta up">cheaper · same volume</span>} />
          </div>
          <div class="grid cols-2" style={{ "margin-bottom": "16px" }}>
            <Card class="pad-lg">
              <CardHead title="Spend breakdown" hint="this month" />
              <div class="row" style={{ gap: "26px", "align-items": "center" }}>
                <Donut items={breakdown().map((b) => ({ color: b.color, value: b.usd }))} center={usd(c()!.monthToDate).replace(".00", "")} centerSub="month to date" />
                <div style={{ flex: 1 }}><HBars items={breakdown().map((b) => ({ name: b.label, value: b.usd, label: usd(b.usd), color: b.color }))} /></div>
              </div>
            </Card>
            <Card class="pad-lg">
              <CardHead title="Estimated daily spend" hint={`last ${days()} days · recorded UTC dates`} />
              <Show when={(c()!.spendSeries ?? []).length > 1} fallback={<div class="empty" style={{ padding: "44px 0" }}>no spend history yet</div>}>
                <Show when={c()!.spendDaysUtcMs} fallback={<AreaSVG data={c()!.spendSeries} max={Math.max(4, ...c()!.spendSeries)} />}>
                  {(dates) => <div style={{ "max-height": "210px", "overflow-y": "auto" }}>
                    <HBars items={dates().map((ms, i) => ({
                      name: new Date(ms).toISOString().slice(0, 10), value: c()!.spendSeries[i],
                      label: usd(c()!.spendSeries[i]),
                    })).reverse()} />
                  </div>}
                </Show>
              </Show>
              <div style={{ "margin-top": "18px" }}><CardHead title="Sovereignty" /></div>
              <p class="muted" style={{ "font-size": "12.5px", "line-height": 1.6, margin: 0 }}>Daily estimates combine a sample of active storage with retrieval estimates from recorded queries. Days without storage samples are omitted.</p>
            </Card>
          </div>
          <Card class="pad-lg">
            <CardHead title="Most expensive queries" hint="cold-tier scans drive retrieval cost" />
            <table class="tbl">
              <thead><tr><th>Query</th><th>Tier</th><th class="num">Scanned</th><th class="num">Cost</th><th>User</th><th>When</th></tr></thead>
              <tbody>
                <Show when={(c()!.expensiveQueries ?? []).length} fallback={<tr><td colspan="6" class="empty" style={{ padding: "24px" }}>no query history yet</td></tr>}>{null}</Show>
                <For each={c()!.expensiveQueries ?? []}>{(q) => (
                  <tr>
                    <td class="mono" style={{ color: "var(--ink)" }}>{q.q}</td>
                    <td><span class={`badge ${q.tier}`}>{q.tier}</span></td>
                    <td class="num">{fmtBytes(q.scanGB)}</td>
                    <td class="num" style={{ color: "var(--warn)" }}>{usd(q.usd)}</td>
                    <td class="mono muted">{q.user}</td><td class="muted">{q.when}</td>
                  </tr>
                )}</For>
              </tbody>
            </table>
          </Card>
        </div>
      </Show>
    </>
  );
}
