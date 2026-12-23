/* Keep a bounded buffer for each subscription. A paused view freezes its
   snapshot while the live buffer continues to receive incoming lines. */
import { createEffect, createSignal, onCleanup, For, Show } from "solid-js";
import { useApi } from "@/store";
import { ViewHead } from "@/ui/primitives";
import type { LogRow, Level } from "@/lib/types";

export default function LiveTail() {
  const api = useApi();
  const [lines, setLines] = createSignal<LogRow[]>([]);
  const [filter, setFilter] = createSignal<"all" | Level>("all");
  const [snapshot, setSnapshot] = createSignal<LogRow[]>();
  let wrap!: HTMLDivElement;
  let follow = true;
  const visible = () => {
    const buffer = snapshot() ?? lines();
    return filter() === "all" ? buffer : buffer.filter(e => e.level === filter());
  };
  const jump = () => queueMicrotask(() => { if (follow && wrap) wrap.scrollTop = wrap.scrollHeight; });
  createEffect(() => {
    setLines([]);
    setSnapshot(undefined);
    follow = true;
    const handle = api().tail(e => {
      setLines(cur => [...cur.slice(-199), e]);
      if (!snapshot()) jump();
    });
    onCleanup(() => handle.stop());
  });

  return <>
    <ViewHead title="Live tail" sub={snapshot() ? "Paused · resume to catch up" : "Newest 200 events"}
      actions={<>
        <div class="seg" role="group" aria-label="Severity">
          <For each={["all", "ERROR", "WARN", "INFO", "DEBUG"] as const}>{l =>
            <button classList={{on: filter() === l}} aria-pressed={filter() === l}
              onClick={() => { setFilter(l); follow = true; jump(); }}>{l.toLowerCase()}</button>}
          </For>
        </div>
        <button class="btn" onClick={() => {
          if (snapshot()) { setSnapshot(undefined); follow = true; jump(); }
          else setSnapshot(lines());
        }}>
          <i class="dot" classList={{streaming: !snapshot()}}/>{snapshot() ? "Resume" : "Pause"}
        </button>
      </>}/>
    <div class="tail-wrap card" tabindex="0" aria-label="Streaming events" ref={wrap}
      onScroll={() => (follow = wrap.scrollTop + wrap.clientHeight >= wrap.scrollHeight - 40)}>
      <For each={visible()} fallback={<p class="empty">{snapshot() ? "No matching events in this snapshot." : "Waiting for matching events…"}</p>}>{e =>
        <div class="tail-line" data-level={e.level}>
          <span class="muted" title={e.ts}>{e.ts?.match(/[T ](\d{2}:\d{2}:\d{2}(?:\.\d{1,3})?)/)?.[1] ?? e.ts}</span>
          <span class="level">{e.level}</span><b>{e.service}</b><span>{e.message}</span>
        </div>}
      </For>
    </div>
  </>;
}
