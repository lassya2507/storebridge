import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { connectHub, retryDelay, type LiveHandlers } from "./live";

// SignalR's client, replaced: each built connection is kept so the test can start, ring and drop it.
const fake = vi.hoisted(() => {
  class Hub {
    handlers = new Map<string, (arg: unknown) => void>();
    reconnecting?: () => void;
    reconnected?: () => void;
    closed?: () => void;
    starts: Array<{ resolve: () => void; reject: (e: unknown) => void }> = [];
    stopped = 0;
    constructor(public url: string, public options: unknown, public retry: { nextRetryDelayInMilliseconds(c: { previousRetryCount: number }): number | null }) {}
    on(name: string, f: (arg: unknown) => void) { this.handlers.set(name, f); }
    onreconnecting(f: () => void) { this.reconnecting = f; }
    onreconnected(f: () => void) { this.reconnected = f; }
    onclose(f: () => void) { this.closed = f; }
    start() { return new Promise<void>((resolve, reject) => this.starts.push({ resolve, reject })); }
    async stop() { this.stopped++; }
  }
  const built: Hub[] = [];
  class HubConnectionBuilder {
    private url = "";
    private options: unknown;
    private retry: Hub["retry"] = { nextRetryDelayInMilliseconds: () => null };
    withUrl(url: string, options: unknown) { this.url = url; this.options = options; return this; }
    withAutomaticReconnect(retry: Hub["retry"]) { this.retry = retry; return this; }
    configureLogging() { return this; }
    build() { const h = new Hub(this.url, this.options, this.retry); built.push(h); return h; }
  }
  return { built, HubConnectionBuilder };
});
vi.mock("@microsoft/signalr", () => ({
  HubConnectionBuilder: fake.HubConnectionBuilder,
  HttpTransportType: { WebSockets: 1 },
  LogLevel: { Warning: 3 },
}));

function handlers() {
  return { changed: vi.fn(), connected: vi.fn(), state: vi.fn() } satisfies Record<keyof LiveHandlers, unknown>;
}

beforeEach(() => {
  fake.built.length = 0;
  vi.useFakeTimers();
});
afterEach(() => vi.useRealTimers());

it("waits 1 s after the first failure, doubling to 30 s, and never gives up", () => {
  expect([0, 1, 2, 4, 5, 20].map(retryDelay)).toEqual([1_000, 2_000, 4_000, 16_000, 30_000, 30_000]);
  connectHub(handlers());
  const [hub] = fake.built;
  expect(hub!.url).toBe("/hub");
  expect(hub!.options).toEqual({ transport: 1 }); // WebSockets only, as the server allows
  expect(hub!.retry.nextRetryDelayInMilliseconds({ previousRetryCount: 1_000 })).toBe(30_000); // never null: keeps trying
});

it("says it is live and re-reads once started, and again after every reconnect", async () => {
  const h = handlers();
  connectHub(h);
  const hub = fake.built[0]!;
  expect(h.state).toHaveBeenLastCalledWith("connecting");

  hub.starts[0]!.resolve();
  await vi.waitFor(() => expect(h.connected).toHaveBeenCalledTimes(1));
  expect(h.state).toHaveBeenLastCalledWith("live");

  hub.reconnecting!();
  expect(h.state).toHaveBeenLastCalledWith("reconnecting");
  hub.reconnected!();
  expect(h.state).toHaveBeenLastCalledWith("live");
  expect(h.connected).toHaveBeenCalledTimes(2);
  hub.closed!();
  expect(h.state).toHaveBeenLastCalledWith("offline");
});

it("passes on a ring that names a panel, and nothing else the server might send", () => {
  const h = handlers();
  connectHub(h);
  const ring = fake.built[0]!.handlers.get("changed")!;
  ring("alerts");
  ring(42);
  ring({ panel: "alerts" });
  expect(h.changed.mock.calls).toEqual([["alerts"]]);
});

it("tries a first start that failed again, 1 s then 2 s later, and stops trying once stopped", async () => {
  const h = handlers();
  const live = connectHub(h);
  const hub = fake.built[0]!;

  hub.starts[0]!.reject(new Error("refused"));
  await vi.advanceTimersByTimeAsync(999);
  expect(hub.starts).toHaveLength(1);
  await vi.advanceTimersByTimeAsync(1);
  expect(hub.starts).toHaveLength(2);
  expect(h.state).toHaveBeenLastCalledWith("offline");

  hub.starts[1]!.reject(new Error("refused"));
  await vi.advanceTimersByTimeAsync(2_000);
  expect(hub.starts).toHaveLength(3);

  await live.stop();
  hub.starts[2]!.reject(new Error("refused"));
  await vi.advanceTimersByTimeAsync(60_000);
  expect(hub.starts).toHaveLength(3); // stopped: no more tries
  expect(hub.stopped).toBe(1);
  expect(h.connected).not.toHaveBeenCalled();
});
