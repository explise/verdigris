import { For, Show, createSignal, onCleanup } from "solid-js";
import { useLocation, useNavigate, useParams } from "@solidjs/router";
import { useConfig } from "@/store";
import { Icon } from "@/ui/Icon";

export function Switcher() {
  const config = useConfig();
  const params = useParams();
  const loc = useLocation();
  const nav = useNavigate();
  const [open, setOpen] = createSignal(false);
  const org = () => config.orgs.find(o => o.id === params.org) ?? config.orgs[0];
  const env = () => config.environments.find(e => e.id === params.env) ?? config.environments[0];
  let trigger!: HTMLButtonElement;
  const close = () => { setOpen(false); trigger.focus(); };
  const go = (orgId: string, envId: string) => {
    close();
    nav(`/${orgId}/${envId}/${loc.pathname.split("/")[3] ?? "logs"}`);
  };
  const outside = (event: MouseEvent) => {
    if (!(event.target as Element).closest(".switcher")) setOpen(false);
  };
  document.addEventListener("click", outside);
  onCleanup(() => document.removeEventListener("click", outside));
  return (
    <div class="switcher" onKeyDown={e => { if (open() && e.key === "Escape") { e.stopPropagation(); close(); } }}
      onFocusOut={e => { if (e.relatedTarget && !e.currentTarget.contains(e.relatedTarget as Node)) setOpen(false); }}>
      <button class="workspace" ref={trigger} aria-expanded={open()} onClick={() => setOpen(!open())}>
        <Icon name="layers" size={19} />
        <span><b>{org()?.name}</b><small>{env()?.label}</small></span>
        <Icon name="down" />
      </button>
      <Show when={open()}>
        <div class="switch-menu">
          <Show when={config.orgs.length > 1}>
            <div class="nav-label">Organization</div>
            <For each={config.orgs}>{o =>
              <button onClick={() => go(o.id, params.env)}>{o.name}{o.id === org()?.id && <Icon name="check"/>}</button>}
            </For>
          </Show>
          <div class="nav-label">Environment</div>
          <For each={config.environments}>{e =>
            <button title={e.region} onClick={() => go(params.org, e.id)}>{e.label}{e.id === env()?.id && <Icon name="check"/>}</button>}
          </For>
        </div>
      </Show>
    </div>
  );
}
