/* Dashboards — pre-aggregated series from the api, drawn on canvas by uPlot. */
import { createResource, onCleanup, Show } from "solid-js";
import type { Api } from "@/lib/api";
import type { Metrics, MetricTile } from "@/lib/types";
import { Loaded, PageHead, Section, Stat } from "@/ui/primitives";
import { Bars, TimeSeries } from "@/charts";
import { count, fmtBytes } from "@/lib/format";

const REFRESH_MS = 30_000;

const change = (t: MetricTile) =>
  t.delta ? `${t.delta > 0 ? "Up" : "Down"} ${Math.abs(t.delta)}% from 1 hour ago` : undefined;

const httpP99 = (h: Metrics["serviceLatency"]) =>
  !h?.samples ? "—" : h.p99UpperMs == null ? `>${count(h.overflowAboveMs)}` : `≤${count(h.p99UpperMs)}`;

const rate = (n: number) => `${n.toLocaleString("en-US", { maximumFractionDigits: n < 10 ? 2 : 0 })} events/s`;
const pct = (n: number) => `${n.toFixed(1)}%`;

export default function Dashboards(props: { api: Api }) {
  const [m, { refetch }] = createResource(() => props.api.metrics());
  const timer = setInterval(() => { if (!document.hidden) refetch(); }, REFRESH_MS);
  onCleanup(() => clearInterval(timer));

  return (
    <div class="page">
      <PageHead title="Dashboards" sub="Ingest and error trends across all stored logs. Refreshes every 30 seconds." />
      <Loaded of={m} retry={refetch}>{(d) => <>
        <dl class="stats">
          <Stat label="Average ingest rate" value={d().tiles.ingest.value} unit={d().tiles.ingest.unit.replace("ev/s", "events/s")} detail={change(d().tiles.ingest)} />
          <Stat label="Error rate" value={d().tiles.errors.value} unit={d().tiles.errors.unit} detail={change(d().tiles.errors)} />
          <Stat label="Stored" value={d().tiles.stored.value} unit={d().tiles.stored.unit} detail={change(d().tiles.stored)} />
          <Stat label="Verdigris HTTP latency, p99" value={httpP99(d().serviceLatency)} unit={d().serviceLatency?.samples ? "ms" : undefined}
            detail={d().serviceLatency?.samples ? `${count(d().serviceLatency!.samples)} requests since this process started` : "No requests measured yet"} />
        </dl>
        <section class="section">
          <TimeSeries title="Ingest rate" data={d().ingestRate} format={rate} height={260} />
        </section>
        <div class="split">
          <section class="section"><TimeSeries title="Error rate" data={d().errorRate} format={pct} token="--error" /></section>
          <Show when={d().p99Source === "demo" && d().p99} fallback={<Volume of={d()} />}>
            {(p99) => <section class="section"><TimeSeries title="Log event duration, p99" data={p99()} format={(n) => `${count(Math.round(n))} ms`} /></section>}
          </Show>
        </div>
        <Show when={d().p99Source === "demo" && d().p99}><Volume of={d()} /></Show>
      </>}</Loaded>
    </div>
  );
}

function Volume(props: { of: Metrics }) {
  const items = () => [...props.of.volumeByService].sort((a, b) => b.gb - a.gb).map((s) => ({ name: s.name, value: s.gb, label: fmtBytes(s.gb) }));
  return (
    <Section title="Stored volume by service" sub="Estimated from each service’s share of events.">
      <Show when={items().length} fallback={<p class="muted">No services have sent logs yet.</p>}><Bars items={items()} /></Show>
    </Section>
  );
}
