import { createResource, createSignal, For, Show } from "solid-js";
import type { Api } from "@/lib/api";
import type { Cost as CostData, TierId } from "@/lib/types";
import { Loaded, PageHead, Section, Segmented, Stat, Tier } from "@/ui/primitives";
import { Bars, Columns } from "@/charts";
import type { Column } from "@/charts/dom";
import { fmtBytes, usd } from "@/lib/format";

const DAY = 86_400_000;
const day = (ms: number) => new Date(ms).toLocaleDateString("en-US", { month: "short", day: "numeric", timeZone: "UTC" });

/** Place samples on a true calendar axis so an unsampled day shows as a gap. */
function spendColumns(c: CostData): Column[] {
  const dates = c.spendDaysUtcMs;
  if (!dates?.length) return c.spendSeries.map((value, i) => ({ value, label: `Day ${i + 1}` }));
  const byDay = new Map(dates.map((ms, i) => [Math.round(ms / DAY), c.spendSeries[i]]));
  const first = Math.round(dates[0] / DAY), last = Math.round(dates[dates.length - 1] / DAY);
  return Array.from({ length: last - first + 1 }, (_, i) => ({ value: byDay.get(first + i) ?? null, label: day((first + i) * DAY) }));
}

const tierOf = (label: string) => /^(hot|warm|cold)\b/i.exec(label)?.[1].toLowerCase() as TierId | undefined;

export default function Cost(props: { api: Api }) {
  const [days, setDays] = createSignal(30);
  const [c, { refetch }] = createResource(days, (d) => props.api.cost(d));

  return (
    <div class="page">
      <PageHead title="Cost" sub="Estimated from what is stored and what has been queried. Your AWS bill is the final figure."
        actions={<Segmented label="Time range" value={days()} onChange={setDays}
          options={[7, 30, 90].map((d) => ({ value: d, label: `${d} days` }))} />} />
      <Loaded of={c} retry={refetch}>{(d) => {
        const range = () => d().rangeDays ?? days();
        const columns = () => spendColumns(d());
        const total = () => d().spendSeries.reduce((a, b) => a + b, 0);
        const saving = () => (d().vsHosted.hosted > 0 ? Math.round((1 - d().vsHosted.ours / d().vsHosted.hosted) * 100) : 0);
        return <>
          <dl class="stats">
            <Stat label={`Projected, next ${range()} days`} value={usd(d().projected)} detail={`At the current rate of ${usd(d().monthToDate)} per month`} />
            <Stat label={`Estimated, last ${range()} days`} value={columns().length ? usd(total()) : "—"} detail={`${d().spendSeries.length} ${d().spendSeries.length === 1 ? "day" : "days"} sampled`} />
          </dl>
          <div class="split">
            <Section title="What makes up the rate" sub="Per month">
              <Bars items={d().breakdown.map((b) => ({ name: b.label, value: b.usd, label: usd(b.usd), tier: tierOf(b.label), quiet: !tierOf(b.label) }))} />
            </Section>
            <Show when={d().vsHosted.hosted > 0}>
              <Section title={saving() > 0 ? `${saving() > 99 ? "Over 99" : `About ${saving()}`}% less than a hosted log service` : "Compared with a hosted log service"} sub="Per month, same stored volume">
                <Bars items={[
                  { name: "Verdigris", value: d().vsHosted.ours, label: usd(d().vsHosted.ours) },
                  { name: "Hosted service", value: d().vsHosted.hosted, label: usd(d().vsHosted.hosted), quiet: true },
                ]} />
                <p class="note">The hosted figure is an illustrative estimate, not a vendor quote.</p>
              </Section>
            </Show>
          </div>
          <section class="section">
            <Show when={columns().length > 1} fallback={<><h2>Estimated daily spend</h2><p class="muted">The chart appears once there are two daily samples.</p></>}>
              <Columns title="Estimated daily spend" items={columns()} format={usd} ends={[columns()[0].label, columns()[columns().length - 1].label]}
                summary={<>Highest: <b>{usd(Math.max(...d().spendSeries))}</b></>} />
              <p class="note">Each day combines one sample of active storage with retrieval estimates for that day’s recorded queries. Days without a sample are left empty.</p>
            </Show>
          </section>
          <Section title="Largest recent queries" sub="Ranked by data scanned. Cold scans drive retrieval cost.">
            <Show when={(d().expensiveQueries ?? []).length} fallback={<p class="muted">No queries have been recorded yet.</p>}>
              <div class="table-wrap">
                <table class="table">
                  <caption class="sr-only">Largest recent queries</caption>
                  <thead><tr><th scope="col">Query</th><th scope="col">Tier</th><th scope="col">Run by</th><th scope="col">When</th><th scope="col" class="num">Scanned</th><th scope="col" class="num">Cost</th></tr></thead>
                  <tbody><For each={[...d().expensiveQueries].sort((a, b) => b.scanGB - a.scanGB)}>{(q) => (
                    <tr>
                      <td class="wide"><code>{q.q}</code></td><td><Tier id={q.tier} /></td>
                      <td class="nowrap">{q.user}</td><td class="nowrap">{q.when}</td>
                      <td class="num">{fmtBytes(q.scanGB)}</td><td class="num">{usd(q.usd)}</td>
                    </tr>
                  )}</For></tbody>
                </table>
              </div>
            </Show>
          </Section>
        </>;
      }}</Loaded>
    </div>
  );
}
