import { createResource, For, Show } from "solid-js";
import { useApi } from "@/store";
import { ViewHead, Card, CardHead, Loaded, Refresh } from "@/ui/primitives";
import { fmtBytes, usd } from "@/lib/format";

export default function Storage() {
  const api = useApi();
  const [storage, {refetch}] = createResource(api, a => a.storage());
  return <>
    <ViewHead title="Storage tiers" sub="Object storage, lifecycle and compaction"
      actions={<Refresh busy={storage.loading} run={refetch}/>}/>
    <Loaded data={storage} retry={refetch}>{s =>
      <div class="view-body grid">
        <Card class="pad-lg">
          <div class="storage-total">
            <div>Stored data<b>{fmtBytes(s.totalGB)}</b></div>
            <div>Monthly storage estimate<b>{usd(s.totalPerMonth)}</b></div>
          </div>
          <div class="tier-strip" aria-hidden="true">
            <For each={s.tiers}>{t =>
              <div style={{ "flex-grow": t.bytesGB, background: `var(--${t.id})` }}/>}
            </For>
          </div>
          <div class="tier-list">
            <For each={s.tiers}>{t =>
              <section>
                <h2><i class="dot" style={{color: `var(--${t.id})`}}/>{t.name}<span>{t.pct}%</span></h2>
                <p class="muted">{t.class}</p>
                <dl class="facts">
                  <div><dt>Size</dt><dd>{fmtBytes(t.bytesGB)}</dd></div>
                  <div><dt>Objects</dt><dd>{t.objects.toLocaleString()}</dd></div>
                  <div><dt>Per month</dt><dd>{usd(t.perMonth)}</dd></div>
                </dl>
              </section>}
            </For>
          </div>
        </Card>
        <div class="grid cols-2">
          <Card class="pad-lg">
            <CardHead title="Lifecycle policy"/>
            <ol class="lifecycle">
              <For each={s.lifecycle}>{rule =>
                <li><b>{rule.at}</b><div>{rule.action.replaceAll("->", "→")}</div></li>}
              </For>
            </ol>
          </Card>
          <Card class="pad-lg">
            <CardHead title="Compaction" right={<span class="badge">{s.compaction.status}</span>}/>
            <dl class="facts">
              <div><dt>Small files</dt><dd>{s.compaction.smallFiles.toLocaleString()}</dd></div>
              <div><dt>Compacted files</dt><dd>{s.compaction.compacted.toLocaleString()}</dd></div>
              <div><dt>Target size</dt><dd>{s.compaction.targetSize}</dd></div>
              <Show when={s.compaction.retiredFiles != null}><div><dt>Retired files</dt><dd>{s.compaction.retiredFiles}</dd></div></Show>
              <Show when={s.compaction.lastRun}><div><dt>Last run</dt><dd>{s.compaction.lastRun}</dd></div></Show>
              <Show when={s.compaction.reclaimedGB != null}><div><dt>Reclaimed</dt><dd>{fmtBytes(s.compaction.reclaimedGB!)}</dd></div></Show>
            </dl>
          </Card>
        </div>
      </div>}
    </Loaded>
  </>;
}
