# Verdigris console

An engineer investigating an incident should be able to answer three questions quickly. What changed? Which service is involved? What will the next scan cost?

## Demo walkthrough

Run `npm run dev` from `web/` and open the URL printed by Vite. Confirm the **Demo data** label before rehearsing. A server with runtime configuration may connect the console to real data.

1. Open **Logs**. The one-hour example shows a burst of errors. Hover over the volume chart or focus it and press the arrow keys to inspect an interval. The chart covers the scanned files. The table counts returned events.
2. Set the level to **ERROR** and service to **auth**. Type `token` into **Filter results** to narrow the returned rows. This filter also accepts trace IDs. All three filters run locally without another scan. Open a message to inspect the trace ID, attributes and raw event. Escape returns focus to the message. The download button exports only the filtered rows.
3. Choose **Examples → Errors by service · SQL** and run the query. The grouped table puts the busiest source of errors first. Shift + Enter adds a line. Enter submits. Demo mode supports this SQL example. Custom SQL requires a live server.
4. Select **Cold** to see the estimate change. Leave confirmation enabled, press **Run query** and cancel at the confirmation screen. Compare the retained result with the pending edit. This walkthrough requires no storage credentials.
5. Use **Ctrl + K** or **⌘ + K** to find **Dashboards**. Review ingest and error rates, then follow **View storage tiers** to compare footprints and monthly estimates. **Cost** changes the projection horizon. Comparisons with hosted services are illustrative.
6. In **Live tail**, pause and change the severity. Resume catches up to the newest 200 events. Alert rules created in demo mode stay in memory for the selected workspace until reload. Settings reflects server configuration and is read-only.

## Visual and interaction rules

- Keep the angular V mark and favicon in sync with `docs/assets/`. Use the theme variables in `src/ui/app.css` for both themes. Green marks an active control, selected workspace action or primary data series. Pair severity colors with text.
- Keep the active environment in the top bar at every width. The Demo data label only appears when mocks are enabled. Respect the system theme on the first visit and remember explicit theme and navigation preferences.
- Geist is bundled locally. Use Geist Mono for queries, timestamps, raw messages and identifiers. Keep headings compact and give numbers tabular spacing.
- Keep the editor and estimate together. Distinguish a draft from submitted results. A failed quote blocks confirmed cold scans. Never show a previous quote as the price of the new draft.
- At desktop widths, opening an event keeps the results beside it. At narrow widths, stack the details above the result list. Keep virtual row heights in sync with the CSS breakpoint in `src/ui/logs.css`.
- Use timestamps only when the response supplies them. Ordered samples without timestamps use oldest/newest labels. Only demo data supplies log-event latency. Show live HTTP p99 with its bucket bound and sample count. Empty telemetry should render an empty state.
- Keep API and wire handling in `src/lib/api.ts` and the transport modules. Use `src/charts` for canvas and SVG rendering. Before shipping, run `scripts/verify.sh --all web` from the repository root and rehearse with both demo data and a live server.
