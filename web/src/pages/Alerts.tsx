import { createResource, createSignal, For, Show } from "solid-js";
import type { Api } from "@/lib/api";
import type { Alert, NewAlert } from "@/lib/types";
import { Dialog, Loaded, PageHead } from "@/ui/primitives";
import { errorText } from "@/lib/format";

export default function Alerts(props: { api: Api }) {
  const [list, { refetch }] = createResource(() => props.api.alerts());
  const [creating, setCreating] = createSignal(false);
  const [doomed, setDoomed] = createSignal<Alert | null>(null);
  const sorted = (l: Alert[]) => [...l].sort((a, b) => Number(b.state === "firing") - Number(a.state === "firing"));
  const firing = (l: Alert[]) => l.filter((a) => a.state === "firing").length;

  return (
    <div class="page">
      <PageHead title="Alerts"
        sub={<Show when={!list.error && list.latest?.length} fallback="Rules that watch the result of a SQL query.">
          {firing(list.latest!) ? <><span class="tone-error">{firing(list.latest!)} firing</span> of {list.latest!.length} rules</> : `None firing of ${list.latest!.length} rules`}
        </Show>}
        actions={<button class="btn primary" onClick={() => setCreating(true)}>Create alert</button>} />
      <Loaded of={list} retry={refetch}>{(d) => (
        <Show when={d().length} fallback={<div class="state"><strong>No alert rules yet</strong><p>Create one to compare a query result with a threshold, and optionally call a webhook when it crosses.</p></div>}>
          <div class="table-wrap" style={{ "margin-top": "32px" }}>
            <table class="table">
              <caption class="sr-only">Alert rules, firing first</caption>
              <thead><tr>
                <th scope="col">State</th><th scope="col">Rule</th><th scope="col">Severity</th>
                <th scope="col" class="num">Current value</th><th scope="col">Sends to</th><th scope="col"><span class="sr-only">Actions</span></th>
              </tr></thead>
              <tbody>
                <For each={sorted(d())}>{(a) => (
                  <tr>
                    <td class="nowrap">
                      <span class={a.state === "firing" ? "tone-error" : "muted"}>{a.state === "firing" ? "Firing" : "OK"}</span>
                      <Show when={a.state === "firing" && a.since !== "—"}><div class="muted">for {a.since.replace(/ ago$/, "")}</div></Show>
                    </td>
                    <td class="wide"><div>{a.name}</div><code class="muted">{a.cond}</code></td>
                    <td>{a.severity.charAt(0).toUpperCase() + a.severity.slice(1)}</td>
                    <td class="num">{a.value}</td>
                    <td class="mono">{a.channel}</td>
                    <td class="num"><button class="btn quiet" aria-label={`Delete ${a.name}`} onClick={() => setDoomed(a)}>Delete</button></td>
                  </tr>
                )}</For>
              </tbody>
            </table>
          </div>
        </Show>
      )}</Loaded>

      <Dialog open={creating()} wide title="Create alert" onClose={() => setCreating(false)}>
        <CreateForm api={props.api} onCancel={() => setCreating(false)} onDone={() => { setCreating(false); refetch(); }} />
      </Dialog>
      <Dialog open={!!doomed()} title="Delete this alert?" onClose={() => setDoomed(null)}>
        <DeleteForm api={props.api} alert={doomed()!} onCancel={() => setDoomed(null)} onDone={() => { setDoomed(null); refetch(); }} />
      </Dialog>
    </div>
  );
}

function useSubmit(action: () => Promise<unknown>, done: () => void) {
  const [busy, setBusy] = createSignal(false);
  const [err, setErr] = createSignal("");
  const submit = async (e: Event) => {
    e.preventDefault();
    setBusy(true); setErr("");
    try { await action(); done(); } catch (x) { setErr(errorText(x)); } finally { setBusy(false); }
  };
  return { busy, err, submit };
}

function CreateForm(props: { api: Api; onCancel: () => void; onDone: () => void }) {
  const [f, setF] = createSignal<NewAlert>({ name: "", sql: "", comparator: "gt", threshold: NaN, severity: "warning", webhook: "" });
  const set = (patch: Partial<NewAlert>) => setF({ ...f(), ...patch });
  const { busy, err, submit } = useSubmit(() => {
    const { webhook, ...rest } = f();
    return props.api.createAlert({ ...rest, name: rest.name.trim(), sql: rest.sql.trim(), ...(webhook?.trim() ? { webhook: webhook.trim() } : {}) });
  }, () => props.onDone());

  return (
    <form class="form" onSubmit={submit}>
      <label class="field"><span>Name</span>
        <input class="input" required pattern=".*\S.*" autofocus value={f().name} onInput={(e) => set({ name: e.currentTarget.value })} /></label>
      <label class="field"><span>SQL query</span>
        <textarea class="input mono" rows="3" required spellcheck={false} placeholder="SELECT count(*) AS v FROM logs WHERE level = 'ERROR'"
          value={f().sql} onInput={(e) => set({ sql: e.currentTarget.value })} />
        <span class="help">Must return one number: a column named <code>v</code>, or the first numeric column.</span></label>
      <div class="form-row">
        <label class="field"><span>Fire when the value is</span>
          <select class="select" value={f().comparator} onChange={(e) => set({ comparator: e.currentTarget.value as NewAlert["comparator"] })}>
            <option value="gt">Above</option><option value="ge">At or above</option><option value="lt">Below</option><option value="le">At or below</option>
          </select></label>
        <label class="field"><span>Threshold</span>
          <input class="input" type="number" step="any" required onInput={(e) => set({ threshold: e.currentTarget.valueAsNumber })} /></label>
        <label class="field"><span>Severity</span>
          <select class="select" value={f().severity} onChange={(e) => set({ severity: e.currentTarget.value as NewAlert["severity"] })}>
            <option value="critical">Critical</option><option value="warning">Warning</option><option value="info">Info</option>
          </select></label>
        <label class="field"><span>Webhook URL (optional)</span>
          <input class="input" type="url" value={f().webhook} onInput={(e) => set({ webhook: e.currentTarget.value })} /></label>
      </div>
      <Show when={err()}><div class="form-error" role="alert">{err()}</div></Show>
      <div class="dialog-actions">
        <button class="btn" type="button" onClick={() => props.onCancel()}>Cancel</button>
        <button class="btn primary" type="submit" disabled={busy()}>{busy() ? "Creating…" : "Create alert"}</button>
      </div>
    </form>
  );
}

function DeleteForm(props: { api: Api; alert: Alert; onCancel: () => void; onDone: () => void }) {
  const target = props.alert;
  const { busy, err, submit } = useSubmit(() => props.api.deleteAlert(target.id), () => props.onDone());
  return (
    <form class="form" onSubmit={submit}>
      <p>“{target.name}” will stop being evaluated. This can’t be undone.</p>
      <Show when={err()}><div class="form-error" role="alert">{err()}</div></Show>
      <div class="dialog-actions">
        <button class="btn" type="button" onClick={() => props.onCancel()}>Cancel</button>
        <button class="btn danger" type="submit" disabled={busy()}>{busy() ? "Deleting…" : "Delete alert"}</button>
      </div>
    </form>
  );
}
