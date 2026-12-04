import { act, cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import type { Alert } from "./alerts";
import type { Coolers } from "./coolers";
import type { Health } from "./health";
import type { Sales } from "./sales";
import type { Api, SignInResult } from "./api";
import { App } from "./App";
import type { Connect, LiveHandlers, LiveState } from "./live";
import { alert } from "./testing";

afterEach(cleanup);

const missing = alert({
  rule: "missing_export", assetId: "pos-export", evidenceFrom: "2026-11-23T19:00:00+00:00", raisedAt: "2026-11-23T19:15:00+00:00",
  severity: "warning", detail: { file: "pos_STORE-001_20261123_1900.csv", grace_minutes: 15 }, createdAt: "2026-11-30T18:45:00+00:00",
});
const cooler = alert();

/** A promise the test settles when it chooses: an answer still on its way. */
function later<T>() {
  let resolve!: (v: T) => void, reject!: (e: unknown) => void;
  const promise = new Promise<T>((res, rej) => ((resolve = res), (reject = rej)));
  return { promise, resolve, reject };
}

/** The API, faked: signed in as STORE-001 unless told otherwise; each read answers from `reads`, in order. */
function fakeApi(over: Partial<Api> = {}, reads: (Alert[] | "signed-out" | Promise<Alert[] | "signed-out">)[] = [[cooler]]) {
  const api = {
    session: vi.fn<Api["session"]>(async () => "STORE-001"),
    signIn: vi.fn<Api["signIn"]>(async () => "ok" as SignInResult),
    signOut: vi.fn<Api["signOut"]>(async () => {}),
    coolers: vi.fn<Api["coolers"]>(async () => ({ limitC: 5, from: null, to: null, coolers: [] }) as Coolers),
    health: vi.fn<Api["health"]>(async () => ({ now: "2026-11-30T19:00:00Z", feeds: [], quarantinedRows: 0, resolved: 0, reasons: [], rejected: [], deadLettered: 0, agent: null, storeTimeZone: "Europe/London" }) as Health),
    sales: vi.fn<Api["sales"]>(async () => ({ currency: "GBP", bucketMinutes: 30, day: null, opens: null, closes: null, from: null, to: null, latestSaleAt: null, buckets: [] }) as Sales),
    alerts: vi.fn<Api["alerts"]>(async () => {
      const next = reads.length > 1 ? reads.shift()! : reads[0]!;
      return next;
    }),
    ...over,
  };
  return api;
}

/** The hub, faked: the test rings it, reconnects it and sets its state. */
function fakeHub() {
  let handlers: LiveHandlers | undefined;
  const hub = {
    stops: 0,
    connect: ((h: LiveHandlers) => {
      handlers = h;
      return { stop: async () => void hub.stops++ };
    }) as Connect,
    ring: (panel: string) => act(() => handlers!.changed(panel)),
    connected: () => act(() => handlers!.connected()),
    state: (s: LiveState) => act(() => handlers!.state(s)),
  };
  return hub;
}

const titles = () => screen.queryAllByRole("heading", { level: 3 }).map((h) => h.textContent);

it("signs in, then reads the store the server names, never the one typed", async () => {
  const api = fakeApi({ session: vi.fn<Api["session"]>().mockResolvedValueOnce(null).mockResolvedValue("STORE-001") });
  render(<App api={api} connect={fakeHub().connect} />);

  fireEvent.change(await screen.findByLabelText("Store ID"), { target: { value: " store-001 " } });
  fireEvent.change(screen.getByLabelText("Access key"), { target: { value: "the-key" } });
  fireEvent.click(screen.getByRole("button", { name: "Sign in" }));

  expect(await screen.findByRole("heading", { level: 1, name: "STORE-001" })).toBeTruthy();
  expect(api.signIn).toHaveBeenCalledWith("store-001", "the-key");
  expect(api.alerts).toHaveBeenCalledWith("STORE-001");
});

it("says when a key is wrong or there were too many tries, and clears the key", async () => {
  const api = fakeApi({
    session: vi.fn<Api["session"]>(async () => null),
    signIn: vi.fn<Api["signIn"]>().mockResolvedValueOnce("refused").mockResolvedValueOnce("too-many"),
  });
  render(<App api={api} connect={fakeHub().connect} />);
  const key = (await screen.findByLabelText("Access key")) as HTMLInputElement;

  for (const message of ["That store ID and key do not match.", "Too many tries. Wait a minute, then try again."]) {
    fireEvent.change(screen.getByLabelText("Store ID"), { target: { value: "STORE-001" } });
    fireEvent.change(key, { target: { value: "a-guess" } });
    fireEvent.click(screen.getByRole("button", { name: "Sign in" }));
    expect((await screen.findByRole("alert")).textContent).toBe(message);
    expect(key.value).toBe("");
  }
  expect(api.alerts).not.toHaveBeenCalled();
});

it("shows the alerts in plain words, in the server's order, with what to check", async () => {
  render(<App api={fakeApi({}, [[missing, cooler]])} connect={fakeHub().connect} />);

  await screen.findByText("COOLER-01 has been at or above 5 °C for 45 minutes");
  expect(titles()).toEqual(["The till's 19:00 export did not arrive", "COOLER-01 has been at or above 5 °C for 45 minutes"]);
  const item = screen.getByText("COOLER-01 has been at or above 5 °C for 45 minutes").closest("li")!;
  expect(within(item).getByText(/probe thermometer/)).toBeTruthy();
  expect(item.className).toContain("severity-critical");
  expect(screen.getByText(/Times are in UTC/)).toBeTruthy();
});

it("shows hostile text from an event as text: no element is ever made from it", async () => {
  const hostile = alert({
    rule: "file_not_read", assetId: '<img src=x onerror="alert(1)">', severity: '"><script>alert(2)</script>',
    detail: { outcome: "<b>bold</b>" },
  });
  const { container } = render(<App api={fakeApi({}, [[hostile]])} connect={fakeHub().connect} />);

  expect(await screen.findByText('<img src=x onerror="alert(1)"> arrived but was not read')).toBeTruthy();
  expect(screen.getByText(/recorded it as <b>bold<\/b>/)).toBeTruthy();
  expect(container.querySelectorAll("img, script, b")).toHaveLength(0);
  expect(container.querySelector("li")!.className).toBe("alert severity-other"); // an unknown severity never reaches the class
});

it("re-reads on an alerts or events ring, shows what happened since, and marks what arrived since it opened as new until seen", async () => {
  const cooled = { ...cooler, since: { what: "cooled", at: "2026-11-23T13:50:00Z", value_c: 4.2 } };
  const api = fakeApi({}, [[cooler], [cooled], [missing, cooled]]);
  const hub = fakeHub();
  render(<App api={api} connect={hub.connect} />);
  await screen.findByText("COOLER-01 has been at or above 5 °C for 45 minutes");
  expect(screen.queryByText("New")).toBeNull(); // there when the page opened: not new
  expect(screen.queryByText("Since then:")).toBeNull();

  hub.ring("door"); // a panel this page does not know: nothing to read
  expect(api.alerts).toHaveBeenCalledTimes(1);
  hub.ring("events"); // what has happened since an alert comes from the events
  expect(await screen.findByText("Back below 5 °C at 13:50 UTC (4.2 °C).")).toBeTruthy();
  expect(screen.getByText("Since then:")).toBeTruthy();
  expect(screen.queryByText("New")).toBeNull(); // the same alert, with more said: not new
  hub.ring("alerts");
  await screen.findByRole("heading", { level: 3, name: "The till's 19:00 export did not arrive" }); // in the list, not the pop-up

  const news = screen.getAllByText("New");
  expect(news).toHaveLength(1);
  expect(within(news[0]!.closest("li")!).getByText("The till's 19:00 export did not arrive")).toBeTruthy();
  fireEvent.click(screen.getByRole("button", { name: "Mark 1 new as seen" }));
  expect(screen.queryByText("New")).toBeNull();
});

const popUpTitles = (container: HTMLElement) => [...container.querySelectorAll(".pop-ups .pop-up-title")].map((p) => p.textContent);

it("pops up each alert that arrives while the page is open, counts the new ones in the tab's title, and closes one when dismissed", async () => {
  document.title = "StoreBridge store dashboard";
  const api = fakeApi({}, [[cooler], [missing, cooler]]);
  const hub = fakeHub();
  const { container, unmount } = render(<App api={api} connect={hub.connect} />);
  await screen.findByText("COOLER-01 has been at or above 5 °C for 45 minutes");
  expect(popUpTitles(container)).toEqual([]); // there when the page opened: no pop-up
  expect(document.title).toBe("STORE-001 · StoreBridge");
  expect(container.querySelector(".pop-ups")!.getAttribute("aria-live")).toBe("polite"); // there before anything pops up

  hub.ring("alerts");
  await vi.waitFor(() => expect(popUpTitles(container)).toEqual(["The till's 19:00 export did not arrive"]));
  const popUp = container.querySelector(".pop-ups .pop-up")!;
  expect(popUp.className).toBe("pop-up severity-warning");
  expect(popUp.textContent).toContain("pos_STORE-001_20261123_1900.csv was due at 19:00 UTC");
  expect(document.title).toBe("(1) STORE-001 · StoreBridge");

  fireEvent.click(screen.getByRole("button", { name: "Dismiss: The till's 19:00 export did not arrive" }));
  expect(popUpTitles(container)).toEqual([]);
  expect(screen.queryByText("New")).toBeNull(); // dismissed is seen: no longer marked new in the list
  expect(document.title).toBe("STORE-001 · StoreBridge");
  expect(titles()).toEqual(["The till's 19:00 export did not arrive", "COOLER-01 has been at or above 5 °C for 45 minutes"]); // still listed

  unmount(); // signed out: the page's own title again
  expect(document.title).toBe("StoreBridge store dashboard");
});

it("pops up at most three new alerts, newest first, counts the rest, shows event text as text, and clears them all when marked seen", async () => {
  const later = ["COOLER-02", "COOLER-03", "COOLER-04", '<img src=x onerror="alert(1)">'].map((assetId) => alert({ assetId }));
  const hub = fakeHub();
  const { container } = render(<App api={fakeApi({}, [[cooler], [...later.reverse(), cooler]])} connect={hub.connect} />);
  await screen.findByText("COOLER-01 has been at or above 5 °C for 45 minutes");

  hub.ring("alerts");
  await vi.waitFor(() => expect(container.querySelectorAll(".pop-ups .pop-up")).toHaveLength(3));
  expect(popUpTitles(container)).toEqual([
    '<img src=x onerror="alert(1)"> has been at or above 5 °C for 45 minutes',
    "COOLER-04 has been at or above 5 °C for 45 minutes",
    "COOLER-03 has been at or above 5 °C for 45 minutes",
  ]);
  expect(screen.getByText("1 more new alert in the list.")).toBeTruthy();
  expect(container.querySelectorAll("img")).toHaveLength(0);
  expect(document.title).toBe("(4) STORE-001 · StoreBridge");

  fireEvent.click(screen.getByRole("button", { name: "Dismiss: COOLER-04 has been at or above 5 °C for 45 minutes" }));
  expect(popUpTitles(container)).toEqual([ // the others stay, and the one counted below moves up
    '<img src=x onerror="alert(1)"> has been at or above 5 °C for 45 minutes',
    "COOLER-03 has been at or above 5 °C for 45 minutes",
    "COOLER-02 has been at or above 5 °C for 45 minutes",
  ]);
  expect(screen.queryByText(/more new alert/)).toBeNull();
  expect(document.title).toBe("(3) STORE-001 · StoreBridge");

  fireEvent.click(screen.getByRole("button", { name: "Mark 3 new as seen" }));
  expect(popUpTitles(container)).toEqual([]);
  expect(screen.queryByText(/more new alert/)).toBeNull();
  expect(document.title).toBe("STORE-001 · StoreBridge");
});

it("re-reads after every (re)connect, since a ring sent while it was away is gone", async () => {
  const api = fakeApi();
  const hub = fakeHub();
  render(<App api={api} connect={hub.connect} />);
  await screen.findByText("COOLER-01 has been at or above 5 °C for 45 minutes");

  hub.connected();
  hub.connected();
  await vi.waitFor(() => expect(api.alerts).toHaveBeenCalledTimes(3));
});

it("never lets an older answer that arrives late replace a newer one", async () => {
  const slow = later<Alert[]>();
  const api = fakeApi({}, [[cooler], slow.promise, [missing, cooler]]);
  const hub = fakeHub();
  render(<App api={api} connect={hub.connect} />);
  await screen.findByText("COOLER-01 has been at or above 5 °C for 45 minutes");

  hub.ring("alerts"); // read 2: slow
  hub.ring("alerts"); // read 3: answers at once
  await screen.findByRole("heading", { level: 3, name: "The till's 19:00 export did not arrive" });
  await act(async () => slow.resolve([cooler])); // read 2's answer, now out of date

  expect(titles()).toEqual(["The till's 19:00 export did not arrive", "COOLER-01 has been at or above 5 °C for 45 minutes"]);
});

it("keeps what it last read when a read fails, and says so", async () => {
  const failing = later<Alert[]>();
  const api = fakeApi({}, [[cooler], failing.promise, [cooler]]);
  const hub = fakeHub();
  render(<App api={api} connect={hub.connect} />);
  await screen.findByText("COOLER-01 has been at or above 5 °C for 45 minutes");

  hub.ring("alerts");
  await act(async () => failing.reject(new Error("503"))); // the server answers 503 to that read
  expect((await screen.findByRole("alert")).textContent).toBe("Could not read the alerts; showing what was last read.");
  expect(titles()).toEqual(["COOLER-01 has been at or above 5 °C for 45 minutes"]);
});

it("shows the live connection's state", async () => {
  const hub = fakeHub();
  render(<App api={fakeApi()} connect={hub.connect} />);
  await screen.findByText("COOLER-01 has been at or above 5 °C for 45 minutes");

  for (const [state, shown] of [["live", "Live"], ["offline", "Offline: showing what was last read"]] as const) {
    hub.state(state);
    expect(screen.getByRole("status").textContent).toBe(shown);
  }
});

it("goes back to sign-in when the session has ended: a read refused, or the hub cut off and the server saying so", async () => {
  const hub = fakeHub();
  const { unmount } = render(<App api={fakeApi({}, ["signed-out"])} connect={hub.connect} />);
  expect(await screen.findByLabelText("Access key")).toBeTruthy();
  expect(hub.stops).toBe(1); // the live connection closed with the dashboard
  unmount();

  const hub2 = fakeHub();
  const api = fakeApi({ session: vi.fn<Api["session"]>().mockResolvedValueOnce("STORE-001").mockResolvedValue(null) });
  render(<App api={api} connect={hub2.connect} />);
  await screen.findByText("COOLER-01 has been at or above 5 °C for 45 minutes");
  hub2.state("reconnecting");
  expect(await screen.findByLabelText("Access key")).toBeTruthy();
});

it("signs out: the server ends the session and the sign-in form comes back", async () => {
  const api = fakeApi();
  render(<App api={api} connect={fakeHub().connect} />);
  fireEvent.click(await screen.findByRole("button", { name: "Sign out" }));

  expect(await screen.findByLabelText("Access key")).toBeTruthy();
  expect(api.signOut).toHaveBeenCalledTimes(1);
});

const day: Coolers = {
  limitC: 5, from: "2026-11-23T00:00:00Z", to: "2026-11-24T00:00:00Z",
  coolers: [{ assetId: "COOLER-01", buckets: [{ at: "2026-11-23T12:00:00Z", minC: 3, maxC: 17.2, defrosting: false }] }],
};

it("draws each cooler with its sentence, and re-reads the coolers on an events ring, not an alerts one", async () => {
  const coolers = vi.fn<Api["coolers"]>(async () => day);
  const api = fakeApi({ coolers });
  const hub = fakeHub();
  render(<App api={api} connect={hub.connect} />);

  const sentence = "COOLER-01: latest 17.2 °C; highest 17.2 °C at 12:00 UTC; at or above 5 °C in 1 five-minute block; 0 defrosts.";
  expect(await screen.findByText(sentence)).toBeTruthy();
  expect(screen.getByRole("img", { name: sentence })).toBeTruthy(); // the chart says the same, for a screen reader
  expect(coolers).toHaveBeenCalledTimes(1);

  hub.ring("alerts");
  hub.ring("events");
  await vi.waitFor(() => expect(coolers).toHaveBeenCalledTimes(2));
  expect(api.alerts).toHaveBeenCalledTimes(3); // the alerts on both rings: what happened since comes from the events
  hub.connected(); // after a reconnect, both
  await vi.waitFor(() => expect(coolers).toHaveBeenCalledTimes(3));
});

it("shows a cooler's name as text, and says so when the coolers could not be read while the alerts still show", async () => {
  const hostile = { ...day, coolers: [{ assetId: "<img src=x onerror=alert(1)>", buckets: day.coolers[0]!.buckets }] };
  const { container } = render(<App api={fakeApi({ coolers: vi.fn<Api["coolers"]>(async () => hostile) })} connect={fakeHub().connect} />);
  expect(await screen.findByRole("heading", { level: 3, name: "<img src=x onerror=alert(1)>" })).toBeTruthy();
  expect(container.querySelector("img")).toBeNull();
  cleanup();

  render(<App api={fakeApi({ coolers: vi.fn<Api["coolers"]>(async () => Promise.reject(new Error("503"))) })} connect={fakeHub().connect} />);
  expect((await screen.findByRole("alert")).textContent).toBe("Could not read the coolers; showing what was last read.");
  expect(await screen.findByText("COOLER-01 has been at or above 5 °C for 45 minutes")).toBeTruthy();
});

it("shows the data health in words, re-read on an events ring, with a hostile reason shown as text", async () => {
  const report: Health = {
    now: "2026-11-30T19:12:05Z", quarantinedRows: 1, resolved: 0, rejected: [], deadLettered: 0, agent: null, storeTimeZone: "Europe/London",
    feeds: [{ connector: "POS", records: 3, files: [{ outcome: "Processed", files: 1, reads: 1 }], lastReceivedAt: "2026-11-30T19:12:03Z", lastDelaySeconds: 2 }],
    reasons: [{ reason: "<img src=x onerror=alert(1)>", rows: 1, lastSource: "pos_bad.csv", lastRow: 4 }],
  };
  const health = vi.fn<Api["health"]>(async () => report);
  const hub = fakeHub();
  const { container } = render(<App api={fakeApi({ health })} connect={hub.connect} />);

  expect(await screen.findByText(/3 records; 1 file read; last heard 30 Nov, 19:12 UTC, 2 s from the store to the cloud\./)).toBeTruthy();
  expect(screen.getByText("1 × <img src=x onerror=alert(1)> (latest: pos_bad.csv, row 4)")).toBeTruthy();
  expect(container.querySelector("img")).toBeNull();
  hub.ring("events");
  await vi.waitFor(() => expect(health).toHaveBeenCalledTimes(2));
  hub.ring("alerts");
  expect(health).toHaveBeenCalledTimes(2);
});

it("warns on the data-health panel when the agent reads the till in another time zone than the dashboard's", async () => {
  const report: Health = {
    now: "2026-11-30T19:12:05Z", feeds: [], quarantinedRows: 0, resolved: 0, reasons: [], rejected: [], deadLettered: 0, storeTimeZone: "Europe/London",
    agent: { lastHeardAt: "2026-11-30T19:12:00Z", pending: 0, dead: 0, oldestStoredAt: null, everySeconds: 60, timeZone: "Asia/Kolkata", sameTimeZone: false },
  };
  render(<App api={fakeApi({ health: vi.fn<Api["health"]>(async () => report) })} connect={fakeHub().connect} />);
  expect(await screen.findByText(/^The store's agent reads the till's times in Asia\/Kolkata, but this dashboard is set to Europe\/London/)).toBeTruthy();
});

it("reads the health again every 30 s with no ring, so an agent gone quiet shows, and stops once signed out", async () => {
  vi.useFakeTimers({ shouldAdvanceTime: true });
  try {
    const quiet: Health = {
      now: "2026-11-30T19:20:00Z", feeds: [], quarantinedRows: 0, resolved: 0, reasons: [], rejected: [], deadLettered: 0,
      agent: { lastHeardAt: "2026-11-30T19:12:00Z", pending: 4, dead: 0, oldestStoredAt: null, everySeconds: 60, timeZone: "Europe/London", sameTimeZone: true },
      storeTimeZone: "Europe/London",
    };
    const health = vi.fn<Api["health"]>().mockResolvedValueOnce({ ...quiet, now: "2026-11-30T19:12:30Z" }).mockResolvedValue(quiet);
    render(<App api={fakeApi({ health })} connect={fakeHub().connect} />);
    expect(await screen.findByText(/^At the store: 4 events waiting to be sent\./)).toBeTruthy();

    await act(async () => void vi.advanceTimersByTime(30_000));
    expect(await screen.findByText(/^Not heard from the store's agent since 30 Nov, 19:12 UTC/)).toBeTruthy();
    expect(health).toHaveBeenCalledTimes(2);

    // Signed out, the dashboard has closed, and its timer with it.
    fireEvent.click(screen.getByRole("button", { name: "Sign out" }));
    expect(await screen.findByLabelText("Access key")).toBeTruthy();
    await act(async () => void vi.advanceTimersByTime(90_000));
    expect(health).toHaveBeenCalledTimes(2);
  } finally {
    vi.useRealTimers();
  }
});

const till: Sales = {
  currency: "GBP", bucketMinutes: 30, day: "2026-11-23", opens: "2026-11-23T18:00:00Z", closes: "2026-11-23T22:00:00Z",
  from: "2026-11-23T18:00:00Z", to: "2026-11-23T22:00:00Z", latestSaleAt: "2026-11-23T19:58:00Z",
  buckets: [
    { at: "2026-11-23T18:00:00Z", sales: 2052.71, cancelled: 0, receipts: 59 },
    { at: "2026-11-23T19:00:00Z", sales: 888.2, cancelled: 12.5, receipts: 42 },
  ],
};

it("draws the sales with their sentence, and re-reads them on an events ring, not an alerts one", async () => {
  const sales = vi.fn<Api["sales"]>(async () => till);
  const hub = fakeHub();
  render(<App api={fakeApi({ sales })} connect={hub.connect} />);

  const sentence = "23 Nov: £2,940.91 from 101 receipts, up to 19:58 UTC; busiest 18:00–18:30 UTC (£2,052.71); £12.50 cancelled. No sales arrived for 18:30–19:00 UTC.";
  expect(await screen.findByText(sentence)).toBeTruthy();
  expect(screen.getByRole("img", { name: sentence })).toBeTruthy(); // the chart says the same, for a screen reader
  expect(sales).toHaveBeenCalledTimes(1);

  hub.ring("alerts");
  hub.ring("events");
  await vi.waitFor(() => expect(sales).toHaveBeenCalledTimes(2));
  hub.connected(); // after a reconnect, every panel
  await vi.waitFor(() => expect(sales).toHaveBeenCalledTimes(3));
});

it("says so when the sales could not be read, and keeps what it last read", async () => {
  const sales = vi.fn<Api["sales"]>().mockResolvedValueOnce(till).mockRejectedValue(new Error("503"));
  const hub = fakeHub();
  render(<App api={fakeApi({ sales })} connect={hub.connect} />);
  expect(await screen.findByText(/^23 Nov: £2,940\.91 from 101 receipts/)).toBeTruthy();

  hub.ring("events");
  expect((await screen.findByRole("alert")).textContent).toBe("Could not read the sales; showing what was last read.");
  expect(screen.getByText(/^23 Nov: £2,940\.91 from 101 receipts/)).toBeTruthy();
});
