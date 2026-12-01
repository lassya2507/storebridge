// The dashboard's API (ADR 016), same origin: the session cookie goes with every request, and no
// script can read it (HttpOnly). Nothing is kept in localStorage.
import type { Alert } from "./alerts";
import type { Coolers } from "./coolers";
import type { Health } from "./health";
import type { Sales } from "./sales";

export type SignInResult = "ok" | "refused" | "too-many" | "failed";

export interface Api {
  /** The session's store, as the server knows it; null when signed out. */
  session(): Promise<string | null>;
  signIn(store: string, key: string): Promise<SignInResult>;
  signOut(): Promise<void>;
  /** The store's newest alerts; "signed-out" when the session has ended. */
  alerts(store: string): Promise<Alert[] | "signed-out">;
  /** The store's coolers over the 24 hours up to its latest reading; "signed-out" when the session has ended. */
  coolers(store: string): Promise<Coolers | "signed-out">;
  /** What reached the cloud from the store's feeds over the last 24 hours; "signed-out" when the session has ended. */
  health(store: string): Promise<Health | "signed-out">;
  /** The store's sales per half hour over the 24 hours up to its latest sale; "signed-out" when the session has ended. */
  sales(store: string): Promise<Sales | "signed-out">;
}

const json = { "Content-Type": "application/json", Accept: "application/json" };

export const httpApi: Api = {
  async session() {
    const r = await fetch("/api/session", { headers: json });
    if (r.status === 401) return null;
    if (!r.ok) throw new Error(`session: ${r.status}`);
    const body: unknown = await r.json();
    const store = typeof body === "object" && body !== null ? (body as { store?: unknown }).store : undefined;
    return typeof store === "string" ? store : null;
  },

  async signIn(store, key) {
    try {
      const r = await fetch("/api/session", { method: "POST", headers: json, body: JSON.stringify({ store, key }) });
      return r.ok ? "ok" : r.status === 401 ? "refused" : r.status === 429 ? "too-many" : "failed";
    } catch {
      return "failed";
    }
  },

  async signOut() {
    await fetch("/api/session", { method: "DELETE" });
  },

  async alerts(store) {
    const r = await fetch(`/api/stores/${encodeURIComponent(store)}/alerts`, { headers: json });
    if (r.status === 401) return "signed-out";
    if (!r.ok) throw new Error(`alerts: ${r.status}`);
    const body: unknown = await r.json();
    if (!Array.isArray(body)) throw new Error("alerts: not a list");
    return body as Alert[];
  },

  async coolers(store) {
    const r = await fetch(`/api/stores/${encodeURIComponent(store)}/coolers`, { headers: json });
    if (r.status === 401) return "signed-out";
    if (!r.ok) throw new Error(`coolers: ${r.status}`);
    const body: unknown = await r.json();
    if (typeof body !== "object" || body === null || !Array.isArray((body as { coolers?: unknown }).coolers)) {
      throw new Error("coolers: not a cooler list");
    }
    return body as Coolers;
  },

  async health(store) {
    const r = await fetch(`/api/stores/${encodeURIComponent(store)}/health`, { headers: json });
    if (r.status === 401) return "signed-out";
    if (!r.ok) throw new Error(`health: ${r.status}`);
    const body: unknown = await r.json();
    if (typeof body !== "object" || body === null || !Array.isArray((body as { feeds?: unknown }).feeds)) {
      throw new Error("health: not a health report");
    }
    return body as Health;
  },

  async sales(store) {
    const r = await fetch(`/api/stores/${encodeURIComponent(store)}/sales`, { headers: json });
    if (r.status === 401) return "signed-out";
    if (!r.ok) throw new Error(`sales: ${r.status}`);
    const body: unknown = await r.json();
    if (typeof body !== "object" || body === null || !Array.isArray((body as { buckets?: unknown }).buckets)) {
      throw new Error("sales: not a sales report");
    }
    return body as Sales;
  },
};
