import { createEffect, createMemo, createSignal, For, onCleanup, Show } from "solid-js";
import { A, useLocation, useNavigate, useParams } from "@solidjs/router";
import { useConfig } from "@/store";
import { Icon } from "@/ui/Icon";
import { Switcher } from "./Switcher";

const NAV = [
  { group: "Observe", items: [
    ["logs", "Logs"], ["tail", "Live tail"], ["dashboards", "Dashboards"], ["alerts", "Alerts"],
  ] },
  { group: "Manage", items: [
    ["pipelines", "Pipelines"], ["storage", "Storage tiers"], ["cost", "Cost"], ["settings", "Settings"],
  ] },
] as const;

const pages = NAV.flatMap(section => [...section.items]);

function PageFinder(props: { base: string }) {
  const navigate = useNavigate();
  const [term, setTerm] = createSignal("");
  const [active, setActive] = createSignal(0);
  const matches = createMemo(() => pages.filter(([, name]) => name.toLowerCase().includes(term().trim().toLowerCase())));
  const shortcut = /Mac|iPhone|iPad/.test(navigator.platform) ? "⌘ K" : "Ctrl K";
  let dialog!: HTMLDialogElement;
  let search!: HTMLInputElement;
  function open() {
    setTerm("");
    setActive(0);
    dialog.showModal();
    search.focus();
  }
  function go(id: string) {
    dialog.close();
    navigate(`${props.base}/${id}`);
  }
  function onKey(event: KeyboardEvent) {
    if ((event.ctrlKey || event.metaKey) && event.key.toLowerCase() === "k" && !document.querySelector("dialog[open], .token-gate")) {
      event.preventDefault();
      open();
    }
  }
  document.addEventListener("keydown", onKey);
  onCleanup(() => document.removeEventListener("keydown", onKey));
  return <>
    <button class="jump" onClick={open} aria-label="Go to page" aria-keyshortcuts="Control+k Meta+k">
      <Icon name="search"/><span>Go to page</span><kbd>{shortcut}</kbd>
    </button>
    <dialog ref={dialog} class="finder" aria-label="Go to page" onClick={e => { if (e.target === dialog) dialog.close(); }}>
      <div class="finder-input">
        <Icon name="search" size={18}/>
        <input ref={search} aria-label="Find a page" placeholder="Find a page" autocomplete="off" value={term()}
          role="combobox" aria-expanded="true" aria-controls="page-list" aria-autocomplete="list"
          aria-activedescendant={matches().length ? "page-" + active() : undefined}
          onInput={e => { setTerm(e.currentTarget.value); setActive(0); }}
          onKeyDown={e => {
            const list = matches();
            if (!list.length) return;
            if (e.key === "Enter") go(list[active()][0]);
            if (e.key === "ArrowDown" || e.key === "ArrowUp") {
              e.preventDefault();
              setActive((active() + list.length + (e.key === "ArrowDown" ? 1 : -1)) % list.length);
              dialog.querySelector("#page-" + active())?.scrollIntoView({ block: "nearest" });
            }
          }}/>
        <button class="icon-btn" aria-label="Close page finder" onClick={() => dialog.close()}><Icon name="close"/></button>
      </div>
      <div id="page-list" role="listbox" aria-label="Pages">
        <For each={matches()} fallback={<p class="empty">No matching pages</p>}>{([id, name], index) =>
          <button id={"page-" + index()} role="option" aria-selected={active() === index()} tabindex="-1"
            onMouseEnter={() => setActive(index())} onClick={() => go(id)}>
            <Icon name={id}/>{name}
          </button>}
        </For>
      </div>
    </dialog>
  </>;
}

export function Sidebar() {
  const config = useConfig();
  const params = useParams();
  const loc = useLocation();
  const base = () => `/${params.org}/${params.env}`;
  const env = () => config.environments.find(e => e.id === params.env) ?? config.environments[0];
  const [dark, setDark] = createSignal(document.documentElement.dataset.theme === "dark");
  const [collapsed, setCollapsed] = createSignal(localStorage.getItem("vdg-rail") === "compact");
  let drawer!: HTMLDialogElement;
  const mobile = matchMedia("(max-width: 800px)");
  const resize = () => { if (!mobile.matches) drawer.close(); };
  mobile.addEventListener("change", resize);
  onCleanup(() => mobile.removeEventListener("change", resize));
  createEffect(() => {
    document.documentElement.dataset.theme = dark() ? "dark" : "light";
  });
  createEffect(() => {
    const id = loc.pathname.split("/")[3];
    const title = pages.find(item => item[0] === id)?.[1];
    document.title = title ? title + " · Verdigris" : "Verdigris";
    drawer.close();
    document.querySelector("main")?.scrollTo(0, 0);
  });
  const brand = <A class="brand" href={base() + "/logs"}><img class="logo" src="/logo.svg" alt=""/>Verdigris</A>;
  const menu = () => <>
    <nav aria-label="Main navigation">
      <For each={NAV}>{section => <>
        <div class="nav-label">{section.group}</div>
        <For each={section.items}>{([id, label]) =>
          <A href={base() + "/" + id} class="nav-item" aria-label={label} title={label} onClick={() => drawer.close()} end>
            <Icon name={id} size={18}/><span>{label}</span>
          </A>}
        </For>
      </>}</For>
    </nav>
    <A class="deployment" href={base() + "/storage"} title={env()?.bucket} aria-label="View storage for this deployment" onClick={() => drawer.close()}>
      <Icon name="cloud" size={18}/>
      <div>{config.mode === "onprem" ? "On-prem" : config.mode === "airgap" ? "Air-gapped" : "Cloud"} storage
        <span>{env()?.bucket}</span>
      </div>
    </A>
  </>;
  return <>
    <header class="masthead">
      <button class="icon-btn mobile-toggle" aria-label="Open navigation" onClick={() => drawer.showModal()}>
        <Icon name="panel" size={19}/>
      </button>
      <div class="identity">
        {brand}
        <button class="icon-btn rail-toggle" aria-label={collapsed() ? "Expand navigation" : "Collapse navigation"}
          aria-expanded={!collapsed()} onClick={() => {
            setCollapsed(!collapsed());
            localStorage.setItem("vdg-rail", collapsed() ? "compact" : "full");
          }}><Icon name="panel" size={17}/></button>
      </div>
      <Switcher/>
      <Show when={config.useMocks}><span class="demo-label">Demo data</span></Show>
      <PageFinder base={base()}/>
      <button class="icon-btn" aria-label={dark() ? "Light mode" : "Dark mode"} title={dark() ? "Light mode" : "Dark mode"} onClick={() => {
        setDark(!dark());
        localStorage.setItem("vdg-theme", dark() ? "dark" : "light");
      }}><Icon name={dark() ? "sun" : "moon"} size={18}/></button>
    </header>
    <aside class="sidebar" classList={{compact: collapsed()}}>{menu()}</aside>
    <dialog class="drawer" ref={drawer} aria-label="Navigation" onClick={e => { if (e.target === drawer) drawer.close(); }}>
      <div class="sidebar">
        <div class="brand"><img class="logo" src="/logo.svg" alt=""/>Verdigris
          <button class="icon-btn" aria-label="Close navigation" onClick={() => drawer.close()}><Icon name="close"/></button>
        </div>
        {menu()}
      </div>
    </dialog>
  </>;
}
