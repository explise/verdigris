import { createResource, For, Show } from "solid-js";
import { useParams } from "@solidjs/router";
import type { Api } from "@/lib/api";
import type { Pipelines as PipelineData } from "@/lib/types";
import { useConfig } from "@/store";
import { Loaded, PageHead, Section, Stat } from "@/ui/primitives";
import { TimeSeries } from "@/charts";
import { count } from "@/lib/format";

const Arrow = () => (
  <div class="arrow" aria-hidden="true">
    <svg viewBox="0 0 48 12"><path d="M6 6h28" stroke="currentColor" stroke-width="1.5" /><path d="M34 3l8 3-8 3z" fill="currentColor" /></svg>
  </div>
);

export default function Pipelines(props: { api: Api }) {
  const [p, { refetch }] = createResource(() => props.api.pipelines());
  const latest = (d: PipelineData) => d.throughput?.[d.throughput.length - 1];
  // "1 / 47s" = one Parquet file every 47 seconds.
  const cadence = (r?: string) => (/^1 \/ (.+)$/.exec(r ?? "")?.[1] ?? "—");

  return (
    <div class="page">
      <PageHead title="Pipelines" sub="How logs get from your workloads into the bucket."
        actions={<button class="btn" disabled={p.loading} onClick={() => refetch()}>{p.loading ? "Refreshing…" : "Refresh"}</button>} />
      <Loaded of={p} retry={refetch}>{(d) => <>
        <dl class="stats">
          <Stat label="Newest log" value={d().ingestLag || "—"} detail="Behind the current time" />
          <Stat label="New Parquet file every" value={cadence(d().parquetRolls)} detail="Average over the stored range" />
          <Show when={latest(d()) !== undefined}><Stat label="Throughput" value={count(Math.round(latest(d())!))} unit="events/s" detail="Latest sample" /></Show>
          <Show when={d().transforms?.length}><Stat label="Dropped before storage" value={d().dropRate} unit="%" detail="By drop rules" /></Show>
        </dl>
        <Section title="Flow"><Flow of={d()} /></Section>
        <Show when={(d().throughput ?? []).length > 1}>
          <section class="section"><TimeSeries title="Ingest throughput" data={d().throughput} format={(n) => `${count(Math.round(n))} events/s`} height={240} /></section>
        </Show>
      </>}</Loaded>
    </div>
  );
}

function Flow(props: { of: PipelineData }) {
  const config = useConfig();
  const params = useParams();
  const bucket = () => config.environments.find((e) => e.id === params.env)?.bucket;
  return (
    <div class="flow">
      <div class="stage"><h3>Collect</h3>
        <ul><For each={props.of.sources ?? []} fallback={<>
          <li><b>HTTP</b><span class="mono">POST /v1/ingest</span></li>
          <li><b>OpenTelemetry</b><span class="mono">POST /v1/otlp/logs</span></li>
        </>}>{(s) => <li><b>{s.name}</b><span>{s.rate}, {count(s.nodes)} {s.nodes === 1 ? "node" : "nodes"}, {s.status}</span></li>}</For></ul>
      </div>
      <Arrow />
      <div class="stage"><h3>Transform</h3>
        <ul><For each={props.of.transforms ?? []} fallback={<li><b>Severity routing</b><span>Picks the storage tier. See Settings for the rules.</span></li>}>
          {(t) => <li><b>{t.name}</b><span>{t.note}{t.dropped ? `, drops ${t.dropped}` : ""}</span></li>}
        </For></ul>
      </div>
      <Arrow />
      <div class="stage"><h3>Store</h3>
        <ul><li><b>Parquet in your bucket</b><span class="mono">{bucket()}</span></li></ul>
      </div>
    </div>
  );
}
