/* ═══════════════════════════════════════════════════════════════════
   uPlot canvas renderer: the SCALE path for time-series.

   One <canvas>, no per-point DOM. Hand it a columnar y[] (ideally straight
   from an Arrow column) and it draws fast. This component owns the uPlot
   lifecycle and re-reads the design tokens when the color scheme changes,
   because a canvas can't inherit CSS variables.
   ═══════════════════════════════════════════════════════════════════ */
import { createEffect, createSignal, on, onCleanup, onMount, Show } from "solid-js";
import uPlot from "uplot";
import "uplot/dist/uPlot.min.css";

export function TimeSeries(props: {
  title: string;
  /** Equal-interval samples, oldest first. */
  data: number[];
  format: (n: number) => string;
  height?: number;
  /** Design token for the line, e.g. "--error". */
  token?: string;
}) {
  let host!: HTMLDivElement;
  let plot: uPlot | null = null;
  const [hover, setHover] = createSignal<number | null>(null);
  const height = () => props.height ?? 200;
  const last = () => props.data[props.data.length - 1];
  const hovered = () => { const h = hover(); return h === null ? undefined : props.data[h]; };

  const build = () => {
    plot?.destroy();
    plot = null;
    if (props.data.length < 2) return;
    const css = getComputedStyle(document.documentElement);
    const token = (name: string) => css.getPropertyValue(name).trim();
    const axisText = token("--text-2"), grid = token("--line"), bg = token("--bg");
    const line = token(props.token ?? "--warm");
    plot = new uPlot({
      width: host.clientWidth || 560,
      height: height(),
      padding: [8, 0, 8, 0],
      legend: { show: false },
      cursor: { y: false, drag: { x: false, y: false }, points: { size: 8, fill: line, stroke: bg, width: 2 } },
      // Zero baseline, scaled to the data so no sample is ever clipped.
      scales: { x: { time: false }, y: { range: (_u, _min, max) => [0, (max || 1) * 1.1] } },
      axes: [
        { show: false },
        { stroke: axisText, grid: { stroke: grid, width: 1 }, ticks: { show: false }, size: 52, space: 36, font: '12px "Geist Variable", system-ui, sans-serif' },
      ],
      series: [{}, { stroke: line, width: 2, points: { show: false } }],
      hooks: { setCursor: [(u) => setHover(u.cursor.idx ?? null)] },
    }, [props.data.map((_, i) => i), props.data], host);
  };

  onMount(() => {
    const ro = new ResizeObserver(() => plot?.setSize({ width: host.clientWidth, height: height() }));
    ro.observe(host);
    const scheme = matchMedia("(prefers-color-scheme: dark)");
    scheme.addEventListener("change", build);
    onCleanup(() => {
      ro.disconnect();
      scheme.removeEventListener("change", build);
      plot?.destroy();
      plot = null;
    });
  });
  createEffect(on(() => props.data, build));

  return (
    <figure>
      <figcaption class="chart-head">
        <h2>{props.title}</h2>
        <Show when={props.data.length > 1}>
          <span class="readout">
            {hovered() === undefined ? "Latest" : `Sample ${hover()! + 1} of ${props.data.length}`}: <b>{props.format(hovered() ?? last())}</b>
          </span>
        </Show>
      </figcaption>
      <Show when={props.data.length < 2}><div class="state">Not enough data to draw a trend yet.</div></Show>
      <div class="plot" ref={host} role="img"
        aria-label={props.data.length > 1
          ? `${props.title}, oldest to newest. Lowest ${props.format(Math.min(...props.data))}, highest ${props.format(Math.max(...props.data))}, latest ${props.format(last())}.`
          : props.title} />
      <Show when={props.data.length > 1}><div class="chart-ends"><span style={{ "padding-left": "52px" }}>Oldest</span><span>Newest</span></div></Show>
    </figure>
  );
}
