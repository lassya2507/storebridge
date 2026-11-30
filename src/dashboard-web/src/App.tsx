import { useCallback, useEffect, useState } from "react";
import type { Api } from "./api";
import { Dashboard } from "./Dashboard";
import type { Connect } from "./live";
import { SignIn } from "./SignIn";

/**
 * Asks the server whose session this is, then shows that store's dashboard or the sign-in form.
 * The store always comes from the server's answer, never from what was typed (ADR 016, decision 2).
 */
export function App({ api, connect }: { api: Api; connect: Connect }) {
  const [store, setStore] = useState<string | null | undefined>(undefined); // undefined: still asking
  const [unreachable, setUnreachable] = useState(false);
  const signedOut = useCallback(() => setStore(null), []);

  useEffect(() => {
    api.session().then(setStore, () => {
      setUnreachable(true);
      setStore(null);
    });
  }, [api]);

  if (store === undefined) return <p className="status">Loading…</p>;
  if (store === null) {
    return <SignIn api={api} onSignedIn={setStore} notice={unreachable ? "Could not reach the server." : null} />;
  }
  return <Dashboard store={store} api={api} connect={connect} onSignedOut={signedOut} />;
}
