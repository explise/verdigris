/* ═══════════════════════════════════════════════════════════════════
   Chart renderer seam.

   Pages import chart components from HERE, never from a concrete renderer.
   When a chart hits the scale wall, swap its renderer here; pages don't change.

     Density rule of thumb:
       ≤ ~300 bars or columns       → DOM (crisp, themeable, accessible)
       time-series, many points     → uPlot (canvas, real-time, millions)
       raw scatter / heatmap        → WebGL (future)

   Rules: marks are square, lengths start at zero, peers share one scale,
   and every hue is paired with a text label.
   ═══════════════════════════════════════════════════════════════════ */
export { Bars, Columns, Composition } from "./dom";
export { TimeSeries } from "./uplot";
