import { createEffect, createResource, For, on, onCleanup, Show } from "solid-js";
import { A, useLocation, useParams } from "@solidjs/router";
import { useApi, useConfig } from "@/store";
import { Scope } from "./Scope";

const NAV = [
  { label: "Explore", items: [["logs", "Logs"], ["tail", "Live tail"], ["dashboards", "Dashboards"], ["alerts", "Alerts"]] },
  { label: "Operate", items: [["storage", "Storage"], ["cost", "Cost"], ["pipelines", "Pipelines"], ["settings", "Settings"]] },
] as const;

/** Log lines oxidizing from fresh copper to deep verdigris. */
function Mark() {
  return (
    <svg viewBox="0 0 48 48" aria-hidden="true">
      <path fill="#C98A55" d="M5 7h30v6H5zM38 7h6v6h-6z" />
      <path fill="#6FB6A9" d="M5 17h20v6H5z" />
      <path fill="#3FA492" d="M5 27h28v6H5z" />
      <path fill="#2B7568" d="M5 37h15v6H5z" />
    </svg>
  );
}

export function Sidebar() {
  const config = useConfig();
  const params = useParams();
  const loc = useLocation();
  const api = useApi();
  const base = () => `/${params.org}/${params.env}`;
  const env = () => config.environments.find((e) => e.id === params.env) ?? config.environments[0];

  // The count is a hint: if it can't be read, show nothing and let the Alerts
  // page report the error.
  const [firing, { refetch }] = createResource(
    () => (params.env ? api() : false),
    (a) => a.alerts().then((l) => l.filter((x) => x.state === "firing").length).catch(() => 0),
  );
  const timer = setInterval(() => { if (!document.hidden) refetch(); }, 60_000);
  onCleanup(() => clearInterval(timer));

  // On narrow screens the nav scrolls sideways; keep the current page in view.
  let nav!: HTMLElement;
  createEffect(on(() => loc.pathname, () => queueMicrotask(() => {
    const a = nav.querySelector<HTMLElement>('[aria-current="page"]');
    if (a) nav.scrollLeft = a.offsetLeft - (nav.clientWidth - a.offsetWidth) / 2;
  })));

  return (
    <div class="sidebar">
      <A class="brand" href={`${base()}/logs`} activeClass="" inactiveClass=""><Mark />Verdigris</A>
      <Scope />
      <nav class="nav" ref={nav} aria-label="Main">
        <For each={NAV}>{(g) => (
          <ul aria-label={g.label}>
            <For each={g.items}>{([id, label]) => (
              <li>
                <A href={`${base()}/${id}`}>
                  {label}
                  <Show when={id === "alerts" && firing.latest}><span class="count">{firing.latest} firing</span></Show>
                </A>
              </li>
            )}</For>
          </ul>
        )}</For>
      </nav>
      <div class="sidebar-foot">
        <span class="mono">{env()?.bucket}</span>
        <span>Logs are stored and queried in this bucket.</span>
      </div>
    </div>
  );
}
