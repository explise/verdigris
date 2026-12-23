import { createResource, For, Show } from "solid-js";
import { useApi, useConfig } from "@/store";
import { ViewHead, Card, CardHead, Loaded } from "@/ui/primitives";

export default function Settings() {
  const api = useApi();
  const config = useConfig();
  const [settings, { refetch }] = createResource(api, a => a.settings());
  return <>
    <ViewHead title="Settings" sub="Read-only deployment configuration. Apply changes on the server."/>
    <Loaded data={settings} retry={refetch}>{s =>
      <div class="grid view-body">
        <Card class="pad-lg">
          <CardHead title="Storage"/>
          <dl class="facts">
            <div><dt>Bucket or path</dt><dd>{s.bucket || "Not configured"}</dd></div>
            <div><dt>Region</dt><dd>{s.region || "—"}</dd></div>
            <Show when={s.iamRole}><div><dt>IAM role</dt><dd>{s.iamRole}</dd></div></Show>
            <div><dt>Default retention</dt><dd>{s.retentionDays} days</dd></div>
          </dl>
        </Card>
        <div class="grid cols-2">
          <Card class="pad-lg">
            <CardHead title="Query execution"/>
            <dl class="facts">
              <div><dt>CPU cores</dt><dd>{s.queryCompute}</dd></div>
              <div><dt>Preferred format</dt><dd>{config.wire.toUpperCase()}</dd></div>
              <div><dt>Cold scan confirmation</dt><dd>{s.confirmColdScans ? "On by default" : "Off by default"}</dd></div>
              <div><dt>Authentication</dt><dd>{config.auth.kind}</dd></div>
            </dl>
          </Card>
          <Card class="pad-lg">
            <CardHead title="Severity routing"/>
            <dl class="facts">
              <For each={s.routing}>{r =>
                <div><dt class="mono">{r.match}</dt><dd><span class={`badge ${r.tier}`}>{r.tier}</span></dd></div>}
              </For>
            </dl>
            <p class="muted hint">Severity controls storage placement. The price per GiB is independent of severity.</p>
          </Card>
        </div>
      </div>}
    </Loaded>
  </>;
}
