/* DOM renderers for low-density charts. Not for high-cardinality time-series. */
import { createSignal, For, JSX, Show } from "solid-js";
import type { TierId } from "@/lib/types";

/** Horizontal bars on one shared scale. The value is always printed. `quiet`
    marks a bar that is context, or that isn't a tier in a list of tiers. */
export function Bars(props: { items: { name: string; value: number; label: string; tier?: TierId; quiet?: boolean }[] }) {
  const max = () => Math.max(...props.items.map((i) => i.value), 0) || 1;
  return (
    <ul class="bars">
      <For each={props.items}>{(it) => (
        <li data-tier={it.tier} data-quiet={it.quiet ? "" : undefined}>
          <span>{it.name}</span>
          <span class="track" aria-hidden="true">
            <Show when={it.value > 0}><span class="fill" style={{ display: "block", width: `${(it.value / max()) * 100}%` }} /></Show>
          </span>
          <span class="value">{it.label}</span>
        </li>
      )}</For>
    </ul>
  );
}

export interface Column { value: number | null; label: string; }

/** Vertical columns over an ordered axis, with a hover readout. A null value is
    a gap in the record, not a zero. */
export function Columns(props: { title: string; items: Column[]; format: (n: number) => string; ends: [string, string]; summary: JSX.Element; height?: number }) {
  const [hover, setHover] = createSignal<number | null>(null);
  const max = () => Math.max(...props.items.map((i) => i.value ?? 0), 0) || 1;
  const active = () => { const h = hover(); return h === null ? undefined : props.items[h]; };
  return (
    <figure>
      <figcaption class="chart-head">
        <h2>{props.title}</h2>
        <span class="readout">
          <Show when={active()} fallback={props.summary}>
            {(a) => <>{a().label}: <b>{a().value === null ? "no sample" : props.format(a().value!)}</b></>}
          </Show>
        </span>
      </figcaption>
      <div class="columns" style={{ height: `${props.height ?? 180}px` }} role="img"
        aria-label={`${props.title}, ${props.ends[0]} to ${props.ends[1]}. Highest ${props.format(max())}.`}
        onMouseLeave={() => setHover(null)}>
        <For each={props.items}>{(it, i) => (
          <div onMouseEnter={() => setHover(i())}>
            <i style={{ height: `${((it.value ?? 0) / max()) * 100}%` }} />
          </div>
        )}</For>
      </div>
      <div class="chart-ends"><span>{props.ends[0]}</span><span>{props.ends[1]}</span></div>
    </figure>
  );
}

/** Tier shares for several measures on the same 0–100% scale. */
export function Composition(props: {
  tiers: { id: TierId; name: string }[];
  measures: { name: string; values: number[] }[];
}) {
  const shares = (v: number[]) => { const t = v.reduce((a, b) => a + b, 0) || 1; return v.map((x) => (x / t) * 100); };
  return (
    <div class="composition">
      <For each={props.measures}>{(m) => (
        <>
          <span>{m.name}</span>
          <div class="bar" role="img" aria-label={`${m.name}: ${shares(m.values).map((s, i) => `${props.tiers[i].name} ${Math.round(s)}%`).join(", ")}`}>
            <For each={shares(m.values)}>{(s, i) => (
              <Show when={s > 0}>
                <div data-tier={props.tiers[i()].id} style={{ width: `${s}%` }} title={`${props.tiers[i()].name}: ${Math.round(s)}%`} />
              </Show>
            )}</For>
          </div>
        </>
      )}</For>
      <div class="composition-key">
        <For each={props.tiers}>{(t) => <span class="key" data-tier={t.id}><span class="swatch" aria-hidden="true" />{t.name}</span>}</For>
      </div>
    </div>
  );
}
