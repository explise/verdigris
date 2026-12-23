/* Token gate — the login surface for token-auth deployments.

   Shown when /config.json says `auth.kind === "token"` and no token is stored,
   or when the backend answers 401 (transport dispatches `auth-required`, e.g.
   the token was revoked). Stores the pasted token in localStorage and reloads
   so every page refetches authenticated. Tokens are issued by an admin
   (`POST /v1/auth/tokens`); the SPA only carries one. */
import { createSignal, onCleanup, Show } from "solid-js";
import { getConfig } from "@/config/runtime";
import { getToken, setToken, clearToken, onAuthRequired } from "@/lib/session";

export function TokenGate(props: { onNeeded: (needed: boolean) => void }) {
  const [needed, setNeeded] = createSignal(getConfig().auth.kind === "token" && !getToken());
  const [rejected, setRejected] = createSignal(false);
  const [value, setValue] = createSignal("");
  props.onNeeded(needed());

  onCleanup(onAuthRequired(() => {
    // With no token stored, nothing was rejected: the user simply hasn't signed in.
    if (getToken()) setRejected(true);
    clearToken();
    setNeeded(true);
    props.onNeeded(true);
  }));

  const submit = (e: Event) => {
    e.preventDefault();
    const t = value().trim();
    if (!t) return;
    setToken(t);
    location.reload();
  };

  return (
    <Show when={needed()}>
      <div class="gate" role="dialog" aria-modal="true" aria-labelledby="gate-title">
        <form onSubmit={submit}>
          <h1 id="gate-title">Enter your API token</h1>
          <p role="status">
            {rejected()
              ? "That token was rejected or has been revoked. Paste a valid token to continue."
              : "This Verdigris deployment requires a token."}
          </p>
          <label class="field">
            <span>API token</span>
            <input class="input mono" type="password" autocomplete="off" value={value()} autofocus
              onInput={(e) => setValue(e.currentTarget.value)} />
          </label>
          <button class="btn primary" type="submit" disabled={!value().trim()}>Continue</button>
          <p>An administrator issues tokens with <code>POST /v1/auth/tokens</code>. Yours is stored only in this browser.</p>
        </form>
      </div>
    </Show>
  );
}
