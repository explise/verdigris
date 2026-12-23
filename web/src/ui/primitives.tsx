/* Presentational primitives shared by pages. Keep pages declarative. */
import { Accessor, createEffect, createUniqueId, For, JSX, Match, ParentProps, Resource, Show, Switch } from "solid-js";
import type { TierId } from "@/lib/types";
import { errorText } from "@/lib/format";

export function PageHead(props: { title: string; sub?: JSX.Element; actions?: JSX.Element }) {
  return (
    <header class="page-head">
      <div>
        <h1>{props.title}</h1>
        <Show when={props.sub}><p>{props.sub}</p></Show>
      </div>
      <Show when={props.actions}><div class="actions">{props.actions}</div></Show>
    </header>
  );
}

export function Section(props: ParentProps<{ title: string; sub?: JSX.Element }>) {
  return (
    <section class="section">
      <header>
        <h2>{props.title}</h2>
        <Show when={props.sub}><p>{props.sub}</p></Show>
      </header>
      {props.children}
    </section>
  );
}

export function Stat(props: { label: string; value: JSX.Element; unit?: string; detail?: JSX.Element }) {
  return (
    <div class="stat">
      <dt>{props.label}</dt>
      <dd>
        <div class="value">{props.value}<Show when={props.unit}><small> {props.unit}</small></Show></div>
        <Show when={props.detail}><div class="detail">{props.detail}</div></Show>
      </dd>
    </div>
  );
}

/** Loading / error / ready for one resource. Reading a failed Solid resource
    re-throws, so pages must go through this instead of calling `res()`. */
export function Loaded<T>(props: { of: Resource<T>; retry: () => void; children: (data: Accessor<T>) => JSX.Element }) {
  const data = () => (props.of.error ? undefined : props.of.latest);
  return (
    <Switch fallback={<div class="state" role="status">Loading…</div>}>
      <Match when={props.of.error}>
        <div class="state" role="alert">
          <strong>Couldn’t load this page</strong>
          <p>{errorText(props.of.error)}</p>
          <button class="btn" onClick={() => props.retry()}>Try again</button>
        </div>
      </Match>
      <Match when={data()}>{(d) => props.children(d as Accessor<T>)}</Match>
    </Switch>
  );
}

export function Tier(props: { id: TierId | string; name?: string }) {
  const label = () => props.name ?? props.id.charAt(0).toUpperCase() + props.id.slice(1);
  return <span class="key" data-tier={props.id}><span class="swatch" aria-hidden="true" />{label()}</span>;
}

export function Segmented<T extends string | number>(props: {
  label: string; value: T; options: { value: T; label: string }[]; onChange: (v: T) => void;
}) {
  const name = createUniqueId();
  return (
    <fieldset class="segmented">
      <legend class="sr-only">{props.label}</legend>
      <For each={props.options}>{(o) => (
        <label>
          <input type="radio" name={name} checked={props.value === o.value} onChange={() => props.onChange(o.value)} />
          {o.label}
        </label>
      )}</For>
    </fieldset>
  );
}

/** Native modal: focus trap, Escape, and inert background come from the browser. */
export function Dialog(props: ParentProps<{ open: boolean; title: string; wide?: boolean; onClose: () => void }>) {
  let el!: HTMLDialogElement;
  const id = createUniqueId();
  createEffect(() => {
    if (props.open && !el.open) el.showModal();
    else if (!props.open && el.open) el.close();
  });
  return (
    <dialog ref={el} class={`dialog ${props.wide ? "wide" : ""}`} aria-labelledby={id}
      onClose={() => props.onClose()} onClick={(e) => e.target === el && props.onClose()}>
      <Show when={props.open}>
        <div class="dialog-body">
          <h2 id={id}>{props.title}</h2>
          {props.children}
        </div>
      </Show>
    </dialog>
  );
}
