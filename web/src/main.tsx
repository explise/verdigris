/* Entry point. Load runtime deployment config BEFORE first render so getConfig()
   is populated everywhere (tenancy, mocks, wire format, feature flags). */
import { render } from "solid-js/web";
import { loadRuntimeConfig } from "@/config/runtime";
import App from "@/App";

import "@fontsource-variable/geist";
import "@fontsource-variable/geist-mono";
import "@/ui/app.css";
import "@/ui/shell.css";
import "@/ui/extra.css";

async function boot() {
  document.documentElement.dataset.theme = localStorage.getItem("vdg-theme") ??
    (matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light");
  await loadRuntimeConfig();
  render(() => <App />, document.getElementById("root")!);
}

boot();
