import { createResource, For, Show } from "solid-js";
import { useApi } from "@/store";
import { ViewHead, Card, CardHead, Stat, Loaded, Refresh } from "@/ui/primitives";
import { TimeSeries } from "@/charts";

export default function Pipelines() {
  const api = useApi();
  const [pipelines, { refetch }] = createResource(api, a => a.pipelines());
  return <>
    <ViewHead title="Pipelines" sub="Log ingestion and Parquet writes" actions={<Refresh busy={pipelines.loading} run={refetch}/>}/>
    <Loaded data={pipelines} retry={refetch}>{p =>
      <div class="view-body grid">
        <div class="grid stat-group cols-2">
          <Stat label="Age of newest record" value={p.ingestLag || "—"}/>
          <Stat label="Estimated Parquet roll cadence" value={p.parquetRolls || "—"}/>
        </div>
        <Show when={p.throughput?.length > 1}>
          <Card class="pad-lg">
            <CardHead title="Ingest throughput" hint="events/s"/>
            <TimeSeries data={p.throughput} height={190} unit="events/s"/>
          </Card>
        </Show>
        <Show when={p.sources?.length || p.transforms?.length} fallback={<div class="card empty">No source or transform details reported by this deployment.</div>}>
          <div class="grid cols-2">
            <Card class="pad-lg">
              <CardHead title="Sources"/>
              <dl class="facts">
                <For each={p.sources}>{s => <div>
                  <dt>{s.name}<small>{s.kind} · {s.nodes} nodes</small></dt>
                  <dd>{s.rate}<small>{s.status}</small></dd>
                </div>}</For>
              </dl>
            </Card>
            <Card class="pad-lg">
              <CardHead title="Transforms" right={<span class="badge">{p.dropRate}% dropped</span>}/>
              <dl class="facts">
                <For each={p.transforms}>{t => <div><dt>{t.name}<small>{t.note}</small></dt><dd>{t.kind}</dd></div>}</For>
              </dl>
            </Card>
          </div>
        </Show>
      </div>}
    </Loaded>
  </>;
}
