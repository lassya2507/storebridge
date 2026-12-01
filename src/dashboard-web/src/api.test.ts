import { afterEach, expect, it, vi } from "vitest";
import { httpApi } from "./api";

afterEach(() => vi.unstubAllGlobals());

/** fetch, faked: answers every request with this status and body, and records what was asked. */
function answer(status: number, body: unknown = null) {
  const fetch = vi.fn<typeof globalThis.fetch>(async () => new Response(body === null ? null : JSON.stringify(body), { status }));
  vi.stubGlobal("fetch", fetch);
  return fetch;
}

it.each([
  [204, "ok"],
  [401, "refused"],
  [429, "too-many"],
  [500, "failed"],
] as const)("a sign-in answered %i is %s", async (status, result) => {
  const fetch = answer(status);
  expect(await httpApi.signIn("STORE-001", "the-key")).toBe(result);
  const [url, init] = fetch.mock.calls[0]!;
  expect([url, init?.method, init?.body]).toEqual(["/api/session", "POST", JSON.stringify({ store: "STORE-001", key: "the-key" })]);
  expect(new Headers(init?.headers).get("Content-Type")).toBe("application/json"); // a form post is refused (415)
});

it("a sign-in that cannot reach the server is failed, not a crash", async () => {
  vi.stubGlobal("fetch", vi.fn(async () => Promise.reject(new TypeError("network"))));
  expect(await httpApi.signIn("STORE-001", "k")).toBe("failed");
});

it("the session is the store the server names; signed out is null; anything else is an error", async () => {
  answer(200, { store: "STORE-001" });
  expect(await httpApi.session()).toBe("STORE-001");
  answer(401);
  expect(await httpApi.session()).toBeNull();
  answer(200, { store: 42 });
  expect(await httpApi.session()).toBeNull();
  answer(503);
  await expect(httpApi.session()).rejects.toThrow("503");
});

it("reads the store's alerts at its own escaped address; a refused read means signed out", async () => {
  const fetch = answer(200, []);
  expect(await httpApi.alerts("STORE/../002")).toEqual([]);
  expect(fetch.mock.calls[0]![0]).toBe("/api/stores/STORE%2F..%2F002/alerts");
  answer(401);
  expect(await httpApi.alerts("STORE-001")).toBe("signed-out");
  answer(404);
  await expect(httpApi.alerts("STORE-002")).rejects.toThrow("404");
  answer(200, { not: "a list" });
  await expect(httpApi.alerts("STORE-001")).rejects.toThrow("not a list");
});

it("signs out with DELETE", async () => {
  const fetch = answer(204);
  await httpApi.signOut();
  expect(fetch.mock.calls[0]![1]?.method).toBe("DELETE");
});

it("reads the store's coolers at its own escaped address; a refused read means signed out; anything else is checked", async () => {
  const fetch = answer(200, { limitC: 5, from: null, to: null, coolers: [] });
  expect(await httpApi.coolers("STORE/1")).toEqual({ limitC: 5, from: null, to: null, coolers: [] });
  expect(fetch.mock.calls[0]![0]).toBe("/api/stores/STORE%2F1/coolers");
  answer(401);
  expect(await httpApi.coolers("STORE-001")).toBe("signed-out");
  answer(200, [1, 2]);
  await expect(httpApi.coolers("STORE-001")).rejects.toThrow("not a cooler list");
});

it("reads the store's data health at its own escaped address; a refused read means signed out; anything else is checked", async () => {
  const fetch = answer(200, { feeds: [] });
  expect(await httpApi.health("STORE/1")).toEqual({ feeds: [] });
  expect(fetch.mock.calls[0]![0]).toBe("/api/stores/STORE%2F1/health");
  answer(401);
  expect(await httpApi.health("STORE-001")).toBe("signed-out");
  answer(200, []);
  await expect(httpApi.health("STORE-001")).rejects.toThrow("not a health report");
});

it("reads the store's sales at its own escaped address; a refused read means signed out; anything else is checked", async () => {
  const fetch = answer(200, { currency: "GBP", bucketMinutes: 30, from: null, to: null, buckets: [] });
  expect(await httpApi.sales("STORE/1")).toEqual({ currency: "GBP", bucketMinutes: 30, from: null, to: null, buckets: [] });
  expect(fetch.mock.calls[0]![0]).toBe("/api/stores/STORE%2F1/sales");
  answer(401);
  expect(await httpApi.sales("STORE-001")).toBe("signed-out");
  answer(200, { buckets: "none" });
  await expect(httpApi.sales("STORE-001")).rejects.toThrow("not a sales report");
});
