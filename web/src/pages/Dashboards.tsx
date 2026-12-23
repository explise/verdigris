import { createResource, For, Show } from "solid-js";
import { A, useParams } from "@solidjs/router";
import { useApi, useConfig } from "@/store";
import { ViewHead, Card, CardHead, Stat, Loaded, Refresh } from "@/ui/primitives";
import { Icon } from "@/ui/Icon";
import { TimeSeries, HBars } from "@/charts";
import { fmtBytes } from "@/lib/format";
import type { Metrics } from "@/lib/types";

export default function Dashboards() {
  const api = useApi();
  const [metrics, { refetch }] = createResource(api, a => a.metrics());
  return <>
    <ViewHead title="Dashboards" sub="Activity across all stored logs"
      actions={<Refresh busy={metrics.loading} run={refetch}/>} />
    <Loaded data={metrics} retry={refetch}>{data => <Overview data={data}/>}</Loaded>
  </>;
}

function Overview(props: { data: Metrics }) {
  const data = props.data;
  const params = useParams();
  const demo = useConfig().useMocks;
  const latency = data.serviceLatency;
  const httpP99 = !latency?.samples ? "—" : latency.p99UpperMs == null
    ? `> ${latency.overflowAboveMs}` : `≤ ${latency.p99UpperMs}`;
  const services = [...data.volumeByService].sort((a,b) => b.gb - a.gb);
  const charts = [
    { name: "Ingest rate", data: data.ingestRate, unit: "events/s", color: "--copper" },
    { name: "Error rate", data: data.errorRate, unit: "%", color: "--coral" },
  ];
  return <div class="view-body grid">
    <div class="grid stat-group cols-4">
      <Stat label="Average ingest" value={data.ingestRate.length ? data.tiles.ingest.value : "—"} unit="events/s"/>
      <Stat label="Error rate" value={data.errorRate.length ? data.tiles.errors.value : "—"} unit="%"/>
      <Stat label="Stored data" value={data.tiles.stored.value} unit="GiB"/>
      <Stat label="Services" value={services.length || "—"}/>
    </div>
    <div class="dashboard-grid">
      <div class="grid">
        <For each={charts}>{chart =>
          <Card class="pad-lg">
            <CardHead title={chart.name} hint={chart.unit}/>
            <Show when={chart.data.length > 1} fallback={<p class="empty">Waiting for more samples.</p>}>
              <TimeSeries data={chart.data} color={chart.color} unit={chart.unit} height={176}/>
            </Show>
          </Card>}
        </For>
      </div>
      <div class="grid dashboard-side">
        <Card class="pad-lg">
          <CardHead title="Storage by service"/>
          <Show when={services.length} fallback={<p class="empty">No service data available.</p>}>
            <div class="service-bars">
              <HBars items={services.map(s => ({ name: s.name, value: s.gb, label: fmtBytes(s.gb) }))}/>
            </div>
            <p class="hint muted">Estimated from each service’s share of events.</p>
          </Show>
          <A class="next-link" href={`/${params.org}/${params.env}/storage`}>View storage tiers <Icon name="arrow"/></A>
        </Card>
        <Show when={demo && data.p99Source === "demo" && data.p99} fallback={
          <Stat label="Verdigris HTTP p99" value={httpP99} unit={latency?.samples ? "ms" : undefined}
            delta={<span class="hint">{(latency?.samples ?? 0).toLocaleString()} requests across all routes since process start</span>}/>
        }>{series =>
          <Card class="pad-lg">
            <CardHead title="Log-event p99" hint="ms" right={<span class="badge">Demo</span>}/>
            <TimeSeries data={series()} unit="ms" color="--cold" height={105}/>
          </Card>}
        </Show>
      </div>
    </div>
  </div>;
}
