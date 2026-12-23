/* Org + environment selects. Both live in the URL (/:org/:env/...), so this is
   the entry point for multi-tenant navigation. On-prem configs ship a single
   org and environment, in which case there is nothing to choose. */
import { For, Show } from "solid-js";
import { useLocation, useNavigate, useParams } from "@solidjs/router";
import { useConfig } from "@/store";

export function Scope() {
  const config = useConfig();
  const params = useParams();
  const loc = useLocation();
  const nav = useNavigate();
  const go = (org: string, env: string) => nav(`/${org}/${env}/${loc.pathname.split("/")[3] ?? "logs"}`);

  return (
    <Show when={config.orgs.length > 1 || config.environments.length > 1}>
      <div class="scope">
        <Show when={config.orgs.length > 1}>
          <select class="select" aria-label="Organization" value={params.org} onChange={(e) => go(e.currentTarget.value, params.env!)}>
            <For each={config.orgs}>{(o) => <option value={o.id} selected={o.id === params.org}>{o.name}</option>}</For>
          </select>
        </Show>
        <Show when={config.environments.length > 1}>
          <select class="select" aria-label="Environment" value={params.env} onChange={(e) => go(params.org!, e.currentTarget.value)}>
            <For each={config.environments}>{(v) => <option value={v.id} selected={v.id === params.env}>{v.label}</option>}</For>
          </select>
        </Show>
      </div>
    </Show>
  );
}
