/* ═══════════════════════════════════════════════════════════════════
   uPlot canvas renderer — the SCALE path for time-series.

   Canvas, ~40KB, built for real-time metric/log dashboards with thousands–
   millions of points. One <canvas>, no per-point DOM. Hand it columnar data
   (x[], y[]) — ideally straight from an Arrow column — and it draws fast.

   This component owns the uPlot lifecycle (create / resize / update / destroy)
   and exposes a plain props API so pages stay renderer-agnostic.
   ═══════════════════════════════════════════════════════════════════ */
import { onCleanup, onMount, createEffect, createSignal, Show } from "solid-js";
import uPlot from "uplot";
import "uplot/dist/uPlot.min.css";

export function UPlotChart(props: {
  /** y-series values. x is synthesized as 0..n unless `x` is provided. */
  data: number[];
  x?: number[];
  unit?: string;
  color?: string;
  fill?: string;
  height?: number;
  max?: number;
}) {
  const [hover, setHover] = createSignal<number>();
  let host!: HTMLDivElement;
  let plot: uPlot | null = null;

  const build = () => {
    const n = props.data.length;
    const xs = props.x ?? Array.from({ length: n }, (_, i) => i);
    // Canvas needs resolved colors rather than CSS custom-property expressions.
    const theme = getComputedStyle(host);
    const token = (name: string) => theme.getPropertyValue(name).trim();
    const color = props.color ? token(props.color) || props.color : token("--copper");
    const fill = props.fill ? token(props.fill) : color;
    const axis = { stroke: token("--ink-faint"), grid: { stroke: token("--line"), width: 1 },
      ticks: { show: false }, font: '11px "Geist Variable", sans-serif' };
    const opts: uPlot.Options = {
      width: host.clientWidth || 560,
      height: props.height ?? 150,
      cursor: { y: false, points: { size: 7 }, drag: { x: false, y: false } },
      hooks: { setCursor: [chart => setHover(chart.cursor.idx ?? undefined)] },
      padding: [10, 4, 8, 0],
      legend: { show: false },
      scales: { x: { time: false }, y: props.max ? { range: [0, props.max] } : {} },
      axes: [
        { show: false },
        { ...axis, size: 44, space: 38, gap: 9 },
      ],
      series: [
        {},
        { stroke: color, width: 1.8, fill: chart => {
          const {top, height} = chart.bbox;
          const gradient = chart.ctx.createLinearGradient(0, top, 0, top + height);
          gradient.addColorStop(0, fill + "40");
          gradient.addColorStop(1, fill + "04");
          return gradient;
        }, points: { show: false } },
      ],
    };
    if (plot) plot.destroy();
    plot = new uPlot(opts, [xs, props.data], host);
  };

  onMount(() => {
    const theme = new MutationObserver(build);
    theme.observe(document.documentElement, { attributes: true, attributeFilter: ["data-theme"] });
    const ro = new ResizeObserver(() => plot && plot.setSize({ width: host.clientWidth, height: props.height ?? 150 }));
    ro.observe(host);
    onCleanup(() => { theme.disconnect(); ro.disconnect(); plot?.destroy(); plot = null; });
  });

  // rebuild when the data identity changes
  createEffect(build);

  const sample = () => props.data[hover() ?? props.data.length - 1]?.toLocaleString(undefined, { maximumFractionDigits: 2 });
  return <figure class="series" aria-label={`Chart sample ${sample()} ${props.unit ?? ""}`}>
    <div ref={host} />
    <figcaption><span>Oldest</span><b>{hover() == null ? "Latest" : "Selected"} · {sample()} {props.unit}</b><span>Newest</span></figcaption>
  </figure>;
}
