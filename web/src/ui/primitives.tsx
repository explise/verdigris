/* Small presentational primitives shared by pages. Keep pages declarative. */
import { JSX, Show, type Resource } from "solid-js";
import { Icon } from "./Icon";

export function ViewHead(props: { title: string; sub?: string; actions?: JSX.Element }) {
  return (
    <div class="view-head">
      <div class="titles">
        <h1>{props.title}</h1>
        <Show when={props.sub}><div class="sub">{props.sub}</div></Show>
      </div>
      <div class="actions">{props.actions}</div>
    </div>
  );
}

export function Card(props: { children: JSX.Element; class?: string }) {
  return <div class={`card ${props.class ?? ""}`}>{props.children}</div>;
}

export function CardHead(props: { title: string; hint?: string; right?: JSX.Element }) {
  return (
    <div class="card-head">
      <h2>{props.title}</h2>
      <Show when={props.hint}><span class="hint">{props.hint}</span></Show>
      <Show when={props.right}><span class="right">{props.right}</span></Show>
    </div>
  );
}

export function Stat(props: { label: string; value: JSX.Element; unit?: string; delta?: JSX.Element; class?: string }) {
  return (
    <div class={`card stat ${props.class ?? ""}`}>
      <div class="label">{props.label}</div>
      <div class="value">{props.value}{props.unit && <small> {props.unit}</small>}</div>
      <Show when={props.delta}><div class="delta">{props.delta}</div></Show>
    </div>
  );
}

export function Badge(props: { kind: string; children: JSX.Element }) {
  return <span class={`badge ${props.kind}`}><span class="dot" style={{ background: "currentColor" }} />{props.children}</span>;
}

export function Refresh(props: { busy: boolean; run: () => void }) {
  return <button class="btn" onClick={() => props.run()} disabled={props.busy}>
    <Icon name="refresh"/>{props.busy ? "Refreshing…" : "Refresh"}
  </button>;
}

export function Loaded<T>(props: { data: Resource<T>; retry: () => void; children: (data: T) => JSX.Element }) {
  return <Show when={props.data.state === "ready" && props.data()} keyed fallback={
    <div class="empty">
      <Show when={props.data.error} fallback={<span role="status">Loading…</span>}>
        <span role="alert">Couldn’t load this view.</span>
        <button class="btn sm" onClick={() => props.retry()}>Retry</button>
      </Show>
    </div>
  }>{data => props.children(data as T)}</Show>;
}
