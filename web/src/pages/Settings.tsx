/* Settings — read-only. The backend has no settings write endpoint; these values
   come from the server's config file, so the page shows them instead of offering
   inputs that can't be saved. */
import { createResource, For, JSX, Show } from "solid-js";
import type { Api } from "@/lib/api";
import { Loaded, PageHead, Section, Tier } from "@/ui/primitives";

const Fact = (props: { label: string; help?: string; children: JSX.Element }) => (
  <div><dt>{props.label}</dt><dd>{props.children}<Show when={props.help}><span class="help">{props.help}</span></Show></dd></div>
);

export default function Settings(props: { api: Api }) {
  const [s, { refetch }] = createResource(() => props.api.settings());
  return (
    <div class="page">
      <PageHead title="Settings" sub="Read from the server’s config file. Edit that file and restart to change a value." />
      <Loaded of={s} retry={refetch}>{(d) => <>
        <Section title="Storage">
          <dl class="facts">
            <Fact label="Bucket" help="The source of truth for your logs."><span class="mono">{d().bucket || "Not configured"}</span></Fact>
            <Show when={d().region}><Fact label="Region"><span class="mono">{d().region}</span></Fact></Show>
            <Show when={d().iamRole}><Fact label="IAM role" help="Used for queries and lifecycle operations."><span class="mono">{d().iamRole}</span></Fact></Show>
            <Fact label="Retention" help="Older objects are deleted by S3 lifecycle rules.">{d().retentionDays} days</Fact>
          </dl>
        </Section>
        <Section title="Query compute">
          <dl class="facts">
            <Fact label="Provisioned" help="More compute makes queries faster. It doesn’t change what storage costs.">{d().queryCompute} vCPU</Fact>
            <Fact label="Confirm cold scans" help="Shows the cost and restore time before a query reads Glacier Flexible.">{d().confirmColdScans ? "On" : "Off"}</Fact>
          </dl>
        </Section>
        <Section title="Severity routing" sub="Decides which tier a log is written to. Severity never changes the price of a GB.">
          <div class="table-wrap">
            <table class="table">
              <caption class="sr-only">Severity routing rules</caption>
              <thead><tr><th scope="col" style={{ width: "224px" }}>Written to</th><th scope="col">When</th></tr></thead>
              <tbody><For each={d().routing}>{(r) => <tr><td><Tier id={r.tier} /></td><td><code>{r.match}</code></td></tr>}</For></tbody>
            </table>
          </div>
        </Section>
      </>}</Loaded>
    </div>
  );
}
