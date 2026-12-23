/* Router + layout. Tenancy lives in the path: /:org/:env/:page.
   `/` redirects to the first org/env from runtime config (single-org on-prem
   still works — it just has one option). */
import { Router, Route, Navigate, RouteSectionProps } from "@solidjs/router";
import { Component, createSignal, Show } from "solid-js";
import { AppProvider, useApi } from "@/store";
import type { Api } from "@/lib/api";
import { Sidebar } from "@/shell/Sidebar";
import { TokenGate } from "@/shell/TokenGate";
import { getConfig } from "@/config/runtime";

import Logs from "@/pages/Logs";
import LiveTail from "@/pages/LiveTail";
import Dashboards from "@/pages/Dashboards";
import Alerts from "@/pages/Alerts";
import Storage from "@/pages/Storage";
import Cost from "@/pages/Cost";
import Pipelines from "@/pages/Pipelines";
import Settings from "@/pages/Settings";

function Layout(props: RouteSectionProps) {
  const [locked, setLocked] = createSignal(false);
  return (
    <AppProvider>
      <div class="app" inert={locked()}>
        <a class="skip-link" href="#view" onClick={(e) => { e.preventDefault(); document.getElementById("view")?.focus(); }}>Skip to content</a>
        <Sidebar />
        <main class="main" id="view" tabindex="-1">{props.children}</main>
      </div>
      <TokenGate onNeeded={setLocked} />
    </AppProvider>
  );
}

/** Remount the page when the org or environment changes, so one tenant's data
    and in-flight state (including a cold-scan approval) never carry over. */
const scoped = (Page: Component<{ api: Api }>) => () => {
  const api = useApi();
  return <Show when={api()} keyed>{(a) => <Page api={a} />}</Show>;
};

function defaultPath() {
  const c = getConfig();
  return `/${c.orgs[0]?.id ?? "default"}/${c.environments[0]?.id ?? "default"}/logs`;
}

export default function App() {
  return (
    <Router root={Layout}>
      <Route path="/:org/:env/logs" component={scoped(Logs)} />
      <Route path="/:org/:env/tail" component={scoped(LiveTail)} />
      <Route path="/:org/:env/dashboards" component={scoped(Dashboards)} />
      <Route path="/:org/:env/alerts" component={scoped(Alerts)} />
      <Route path="/:org/:env/storage" component={scoped(Storage)} />
      <Route path="/:org/:env/cost" component={scoped(Cost)} />
      <Route path="/:org/:env/pipelines" component={scoped(Pipelines)} />
      <Route path="/:org/:env/settings" component={scoped(Settings)} />
      <Route path="*" component={() => <Navigate href={defaultPath()} />} />
    </Router>
  );
}
