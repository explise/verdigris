# Verdigris Frontend — Status & Roadmap

Frontend status as of 2026-11-30, based on merged `main`. See the
[product roadmap](../ROADMAP.md) for backend and release gates.

The [public homepage and docs](https://explise.github.io/verdigris/) ship through
GitHub Pages. The homepage includes the ingest, Parquet/S3, and query diagrams
with reduced-motion support. The product UI runs through `vdg serve` for live
use and supports demo data in standalone development.

There are **two frontends** in this repo, on purpose:

| | `frontend/` | `web/` |
|---|---|---|
| **What** | Original design prototype | Production rebuild |
| **Stack** | Vanilla JS + CSS + inline SVG, no build | Vite + SolidJS + TS + uPlot, Arrow-ready |
| **Runs** | Open `index.html` (or served by `vdg` at `:8080`) | `npm run dev` → `:5173`; `npm run build` → `dist/` |
| **Data** | Wired to the **live backend** (`USE_MOCKS=false` in `api.js`) | Live when served by `vdg`; demo data in standalone development |
| **Purpose** | Fast iteration, visual + contract reference | Virtualized results, canvas charts, single-tenant on-prem |

The prototype is the reference; `web/` is where the real product goes. Both render the same 8 pages and share the same design language and data contract.

---

## ✅ Done

### Prototype (`frontend/`)
- 8 pages: Logs, Live tail, Dashboards, Alerts, Storage tiers, Cost, Pipelines, Settings.
- Hash router, sidebar nav, env dropdown switcher.
- Logs: query bar, severity histogram (scale-normalized), tier pills with **live cost estimate**, expandable JSON rows, **cold-scan confirm gate**, dynamic footer (events/files/elapsed/engine from `stats`).
- Live tail: streaming with pause/resume + level filter that applies **retroactively** to on-screen lines.
- Wired to the live `vdg` backend; `api.js` adapts backend shapes (parses `attrs_json`, etc.).
- Design system in `styles.css` (oxidized-copper green tokens in `:root`).
- Headless render check: `node frontend/_verify.js`.
- Docs: `frontend/AGENTS.md` (full contract), `frontend/CLAUDE.md` (pointer).

### Web app (`web/`) — the scale rebuild
- **Builds green** (`npm run build`, ~100 KB gzip) and **typechecks clean** (`npm run typecheck`).
- Fully wired: `main.tsx` (loads runtime config → mounts) + `App.tsx` (router) + all 8 pages.
- **Decoupling seams in place:**
  - Data — `lib/api.ts` (+ `transport.ts`, `mock.ts`): the single backend swap point. Mock-vs-HTTP per config.
  - Deployment/tenancy — `config/runtime.ts`: cloud / on-prem / airgap, orgs, envs, feature flags via `/config.json`.
  - Charts — `charts/index.ts`: SVG (low-density) + uPlot canvas (time-series). Swap per chart here.
  - Design tokens — `:root` in `ui/app.css`.
- **Scale primitives working:** virtualized log table (`@tanstack/solid-virtual`, ~30 of N rows in DOM), uPlot canvas charts on Dashboards/Pipelines.
- **Routing:** `/:org/:env/:page` in the browser. The shipped backend serves a single table and flat on-prem paths. Server-enforced tenant isolation remains open.
- **Arrow IPC:** `lib/arrow.ts` and `transport.ts` negotiate Arrow, lazily decode it to rows, and accept JSON responses.
- **Rows-first query results:** the Logs explorer requests results with `histogram: false`, loads activity separately, and uses the selected tiers in both. [Integration evidence](https://github.com/explise/verdigris/pull/89)
- **Query history and alerts:** the Cost page reads `expensiveQueries` from persisted history. SQL alert rules and their latest state are available in the UI.
- Contract is typed in `lib/types.ts` — the authoritative shape spec.

### Cross-cutting
- **Backend integration probed** end-to-end; remaining gaps are tracked as GitHub issues (see epic #34).
- Engine label aligned to **`datafusion`** (ADR-001) across both UIs and mocks.
- Pricing/contract docs: product spec in `CLAUDE.md`; frontend pointer section added there.

---

## 🔧 To do later

### Frontend — `web/` (the path to production)
1. ~~**Point `web/` at the live backend.**~~ **DONE (2026-07-04).** `vdg serve` emits `/config.json` with `useMocks:false`; `web/dist` is served by the binary (built into the image). Every page verified against live `vdg`.
2. ~~**Wire `web/` transport to the real tenancy paths.**~~ **DONE.** `transport.ts` maps to flat `/v1/...` in `onprem`/`airgap` mode; the cloud multi-org path is retained for later.
3. ~~**Real Arrow round-trip.**~~ **DONE (2026-07-04).** `/v1/query` content-negotiates Arrow IPC (rows as a columnar body; stats/histogram in `x-verdigris-*` headers); `queryTable` in `transport.ts` decodes it (lazy `apache-arrow`) and `api.ts` normalizes `ts`. Verified by decoding real backend bytes with the shipped `apache-arrow`. Backend casts `Utf8View`→`Utf8` so any Arrow decoder can read the wire. Feeding Arrow columns straight into uPlot (vs materialized arrays) remains a later optimization.
4. ~~**`web/` interactivity parity with the prototype.**~~ **DONE.** Run button (and Enter) re-executes the query via a `submitted` signal; the cold gate's "Restore & run" also executes.
5. **uPlot over Arrow columns** — feed `x[]`/`y[]` straight from Arrow columns instead of materialized arrays (the real scale win).
7. **DuckDB-Wasm (phase 2)** — `duckdbWasm` feature flag exists; wire client-side re-aggregation/zoom over Arrow result sets (Grafana-beating interaction, on-brand with the engine).
8. ~~**Code-split `apache-arrow`.**~~ **DONE.** The query transport loads the decoder on demand when it receives Arrow IPC.

### Frontend — `frontend/` prototype
9. **Offline fallback.** With `USE_MOCKS=false`, opening `index.html` standalone shows fetch errors on every page but Live tail. *Partial:* setting `window.VDG_FORCE_MOCKS = true` before `api.js` loads now forces mock mode without editing files (manual opt-in). An *automatic* "fall back to mocks if no backend responds" path remains an open decision (see below).
10. ~~**`_verify.js` can't run offline anymore**~~ **FIXED (2026-07-05).** The harness sets `window.VDG_FORCE_MOCKS` so `api.js` serves mocks, and stubs `fetch` to fail loudly if a page bypasses the flag. `node frontend/_verify.js` passes offline again (all 8 pages).

### Cross-cutting / product
11. ~~**Pricing rates swapped in client `TIER_ECON`**~~ — **FIXED.** `warm:0.03` (Glacier Instant per-GET), `cold:0.01` (Glacier Flexible standard) per `CLAUDE.md`, in both `frontend/api.js` and `web/src/lib/types.ts`.
12. **Brand consistency.** The homepage and docs have a Verdigris mark. Check any remaining branding differences in the app shells.
13. **Real-engine footer copy** — UI now reads `stats.engine`; confirm product wants "datafusion" surfaced to users vs a friendlier label.

### Depends on backend (tracked as GitHub issues)
14. ~~**`/v1/tail` streaming (SSE/WebSocket)**~~ **DONE (2026-07-04).** Backend serves `GET /v1/tail` as SSE; `web/` Live Tail consumes it via `EventSource` (falls back to the mock ticker in mock mode). Note: `EventSource` can't send an `Authorization` header — front a token via query param / ingress auth when `[auth]` is on.
15. ~~**`scanGB` time-range pruning.**~~ **DONE.** The Logs explorer sends the draft SQL or log-search expression and selected tiers to `/v1/query/estimate`. The backend shares file selection between estimate and execution.
16. **Dashboard p99 remains modeled.** The service request-latency histogram is available at `/metrics`. The dashboard needs a measured latency source. [#27](https://github.com/explise/verdigris/issues/27)
17. **`attrs` as an object** instead of `attrs_json` string (currently parsed client-side).

---

### Backend follow-ups

- Live tail ships over SSE. The broader delivery and resume guarantees remain open under [#62](https://github.com/explise/verdigris/issues/62).
- Built-in dashboards are live. Exact aggregate reuse is opt-in under `query.dashboard_snapshot_cache`. Saved queries, user-defined dashboards, and measured dashboard latency remain open. [#91](https://github.com/explise/verdigris/pull/91)
- Historical daily spend, typed attributes, and alert delivery guarantees remain open. [#33](https://github.com/explise/verdigris/issues/33) · [#22](https://github.com/explise/verdigris/issues/22) · [#28](https://github.com/explise/verdigris/issues/28)

## Decisions & known issues
- **Two-frontend strategy is intentional**, not duplication: prototype = reference/disposable, `web/` = production. Don't delete the prototype.
- **Engine is DataFusion** (ADR-001), even though early product copy said DuckDB. UIs read `stats.engine`.
- **Severity never prices anything** — routing is placement only (core product principle, reflected in Settings copy). Keep it.
- **Open question:** should the prototype keep a mock fallback for offline demos, or stay strictly pointed at the live backend?

## Where things live
- Product spec & principles → `CLAUDE.md`
- Prototype contract / how to extend → `frontend/AGENTS.md`
- Web app contract / seams → this doc + inline headers in `web/src/lib/*`
- Backend gaps → GitHub issues (epic #34)
- Data contract (authoritative shapes) → `web/src/lib/types.ts`
