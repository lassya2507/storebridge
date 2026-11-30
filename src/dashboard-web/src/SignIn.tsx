import { useState, type FormEvent } from "react";
import type { Api, SignInResult } from "./api";

const MESSAGES: Record<Exclude<SignInResult, "ok">, string> = {
  refused: "That store ID and key do not match.",
  "too-many": "Too many tries. Wait a minute, then try again.",
  failed: "Could not reach the server.",
};

/** A store's ID and access key, until sign-in through the identity provider exists (ADR 016). */
export function SignIn({ api, onSignedIn, notice }: { api: Api; onSignedIn: (store: string) => void; notice: string | null }) {
  const [store, setStore] = useState("");
  const [key, setKey] = useState("");
  const [message, setMessage] = useState<string | null>(notice);
  const [busy, setBusy] = useState(false);

  async function submit(e: FormEvent) {
    e.preventDefault();
    setBusy(true);
    const result = await api.signIn(store.trim(), key);
    if (result === "ok") {
      const session = await api.session().catch(() => null); // the server's store, not what was typed
      setBusy(false);
      if (session) onSignedIn(session);
      else setMessage(MESSAGES.failed);
      return;
    }
    setBusy(false);
    setKey("");
    setMessage(MESSAGES[result]);
  }

  return (
    <main className="sign-in">
      <h1>StoreBridge</h1>
      <p>Sign in to your store's dashboard.</p>
      <form onSubmit={submit}>
        <label>
          Store ID
          <input value={store} onChange={(e) => setStore(e.target.value)} autoComplete="username" required />
        </label>
        <label>
          Access key
          <input type="password" value={key} onChange={(e) => setKey(e.target.value)} autoComplete="current-password" required />
        </label>
        <button type="submit" disabled={busy}>
          Sign in
        </button>
        {message && (
          <p role="alert" className="error">
            {message}
          </p>
        )}
      </form>
    </main>
  );
}
