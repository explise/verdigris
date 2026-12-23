import { createResource, For, Show } from "solid-js";
import type { Api } from "@/lib/api";
import { Loaded, PageHead, Section, Tier } from "@/ui/primitives";
import { Composition } from "@/charts";
import { count, fmtBytes, usd } from "@/lib/format";

export default function Storage(props: { api: Api }) {
  const [s, { refetch }] = createResource(() => props.api.storage());
  return (
    <div class="page">
      <PageHead title="Storage"
        sub={<Show when={!s.error && s.latest} fallback="Logs move to cheaper storage as they age.">
          {(d) => <>{fmtBytes(d().totalGB)} stored for {usd(d().totalPerMonth)} per month. Logs move to cheaper storage as they age.</>}
        </Show>}
        actions={<button class="btn" disabled={s.loading} onClick={() => refetch()}>{s.loading ? "Refreshing…" : "Refresh"}</button>} />
      <Loaded of={s} retry={refetch}>{(d) => <>
        <Section title="Where the data is, and what it costs">
          <Composition tiers={d().tiers} measures={[
            { name: "Stored", values: d().tiers.map((t) => t.bytesGB) },
            { name: "Cost", values: d().tiers.map((t) => t.perMonth) },
          ]} />
          <div class="table-wrap" style={{ "margin-top": "24px" }}>
            <table class="table">
              <caption class="sr-only">Storage by tier</caption>
              <thead><tr>
                <th scope="col">Tier</th><th scope="col">Storage class</th>
                <Show when={d().tiers.some((t) => t.age)}><th scope="col">Log age</th></Show>
                <th scope="col" class="num">Objects</th><th scope="col" class="num">Stored</th><th scope="col" class="num">Cost per month</th>
              </tr></thead>
              <tbody><For each={d().tiers}>{(t) => (
                <tr>
                  <th scope="row"><Tier id={t.id} name={t.name} /></th>
                  <td class="nowrap">{t.class}</td>
                  <Show when={d().tiers.some((x) => x.age)}><td class="nowrap">{t.age}</td></Show>
                  <td class="num">{count(t.objects)}</td><td class="num">{fmtBytes(t.bytesGB)}</td><td class="num">{usd(t.perMonth)}</td>
                </tr>
              )}</For></tbody>
              <tfoot><tr>
                <th scope="row">Total</th><td /><Show when={d().tiers.some((t) => t.age)}><td /></Show><td />
                <td class="num">{fmtBytes(d().totalGB)}</td><td class="num">{usd(d().totalPerMonth)}</td>
              </tr></tfoot>
            </table>
          </div>
        </Section>
        <div class="split">
          <Section title="Lifecycle" sub="S3 applies these rules to each object by age.">
            <dl class="facts"><For each={d().lifecycle}>{(l) => (
              <div><dt>{sentence(l.at)}</dt><dd>{sentence(l.action.replace(/->/g, "→"))}</dd></div>
            )}</For></dl>
          </Section>
          <Section title="Compaction" sub={`Merges small Parquet files toward ${d().compaction.targetSize}, so queries open fewer objects.`}>
            <dl class="facts">
              <div><dt>Status</dt><dd>{sentence(d().compaction.status)}</dd></div>
              <div><dt>Small files</dt><dd>{count(d().compaction.smallFiles)}</dd></div>
              <div><dt>Compacted files</dt><dd>{count(d().compaction.compacted)}</dd></div>
              <Show when={d().compaction.reclaimedGB !== undefined}><div><dt>Reclaimed this week</dt><dd>{fmtBytes(d().compaction.reclaimedGB!)}</dd></div></Show>
              <Show when={d().compaction.lastRun}><div><dt>Last run</dt><dd>{d().compaction.lastRun}</dd></div></Show>
            </dl>
          </Section>
        </div>
      </>}</Loaded>
    </div>
  );
}

const sentence = (s: string) => s.charAt(0).toUpperCase() + s.slice(1);
