/* Live tail — streaming via the api.tail seam (mock ticker or SSE).
   Caps DOM nodes at 200 and follows the newest line unless the user scrolls up.
   Pausing holds new lines rather than dropping them. */
import { createSignal, For, onCleanup, Show } from "solid-js";
import type { Api } from "@/lib/api";
import type { Level, LogRow } from "@/lib/types";
import { PageHead, Segmented } from "@/ui/primitives";
import { splitTs } from "@/lib/format";

const KEEP = 200;

export default function LiveTail(props: { api: Api }) {
  const [lines, setLines] = createSignal<LogRow[]>([]);
  const [held, setHeld] = createSignal<LogRow[]>([]);
  const [filter, setFilter] = createSignal<"all" | Level>("all");
  const [paused, setPaused] = createSignal(false);
  const [follow, setFollow] = createSignal(true);
  let scroller!: HTMLDivElement;

  // Buffer ALL levels; the list is a filtered view, so changing the level
  // applies to lines already on screen, not just new ones.
  const visible = () => (filter() === "all" ? lines() : lines().filter((e) => e.level === filter()));
  const toEnd = () => queueMicrotask(() => { if (scroller) scroller.scrollTop = scroller.scrollHeight; });

  const stream = props.api.tail((e) => {
    if (paused()) return void setHeld((cur) => [...cur, e].slice(-KEEP));
    setLines((cur) => [...cur, e].slice(-KEEP));
    if (follow()) toEnd();
  });
  onCleanup(() => stream.stop());

  const toggle = () => {
    if (paused()) { setLines((cur) => [...cur, ...held()].slice(-KEEP)); setHeld([]); if (follow()) toEnd(); }
    setPaused(!paused());
  };

  return (
    <div class="page fixed">
      <PageHead title="Live tail" sub={`New logs as they are written. Shows the last ${KEEP} lines.`}
        actions={<>
          <Segmented label="Level" value={filter()} onChange={setFilter}
            options={[{ value: "all", label: "All" }, { value: "ERROR", label: "Error" }, { value: "WARN", label: "Warn" }, { value: "INFO", label: "Info" }, { value: "DEBUG", label: "Debug" }]} />
          <button class="btn" onClick={toggle}>
            {paused() ? `Resume${held().length ? ` (${held().length === KEEP ? `${KEEP}+` : held().length} new)` : ""}` : "Pause"}
          </button>
        </>} />
      <div class="tail">
        <div class="tail-scroll" ref={scroller} tabindex="0" role="log" aria-live="off" aria-label="Log stream"
          onScroll={() => setFollow(scroller.scrollTop + scroller.clientHeight >= scroller.scrollHeight - 40)}>
          <For each={visible()} fallback={<div class="log-row muted" style={{ display: "block" }}>Waiting for new logs…</div>}>{(e) => (
            <div class="log-row" data-level={e.level}>
              <div class="t"><span class="date">{splitTs(e.ts).date} </span>{splitTs(e.ts).time}<span class="ms">{splitTs(e.ts).ms}</span></div>
              <div class="l">{e.level}</div><div class="s">{e.service}</div><div class="m">{e.message}</div>
            </div>
          )}</For>
        </div>
        <Show when={!follow()}><button class="btn jump" onClick={() => { setFollow(true); toEnd(); }}>Jump to newest</button></Show>
      </div>
    </div>
  );
}
