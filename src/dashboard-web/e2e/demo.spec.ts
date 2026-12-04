import { execFileSync } from "node:child_process";
import { expect, test } from "@playwright/test";

// A store manager's view of the replayed day, in Google Chrome (tools/demo_check.py starts the demo).
// The page must run under its Content Security Policy with nothing refused, the hub's rings must come
// over its WebSocket, and each alert must appear while the page is open. Prints one line,
// DEMO_RESULT {...}, which demo_check.py reads for its checks and timings.

declare global {
  interface Window {
    cspViolations: string[];
  }
}

const ALERTS = [
  ["cooler_warm", /COOLER-01 has been at or above 5 °C for \d+ minutes/],
  ["missing_export", /The till's 19:00 export did not arrive/],
] as const;

test("a store manager watches the day's alerts arrive", async ({ page }) => {
  const key = process.env.DASHBOARD_STORE_KEY ?? "";
  expect(key, "DASHBOARD_STORE_KEY must be set").not.toBe("");

  // Whatever the browser refuses under the policy, two ways: the event, and the console's message.
  await page.addInitScript(() => {
    window.cspViolations = [];
    document.addEventListener("securitypolicyviolation", (e) => window.cspViolations.push(`${e.violatedDirective} ${e.blockedURI}`));
  });
  const refused: string[] = [];
  page.on("console", (m) => {
    if (/Content Security Policy|Refused to/i.test(m.text())) refused.push(m.text());
  });
  const sockets: { url: string; rings: number; closed: boolean }[] = [];
  page.on("websocket", (ws) => {
    const socket = { url: ws.url(), rings: 0, closed: false };
    sockets.push(socket);
    ws.on("framereceived", (f) => {
      if (typeof f.payload === "string" && f.payload.includes('"target":"changed"')) socket.rings++;
    });
    ws.on("close", () => (socket.closed = true));
  });
  const polled: string[] = []; // any hub traffic over plain HTTP but the negotiation
  page.on("request", (r) => {
    const path = new URL(r.url()).pathname;
    if (path.startsWith("/hub") && path !== "/hub/negotiate") polled.push(`${r.method()} ${path}`);
  });

  await page.goto("/");
  await page.getByLabel("Store ID").fill("STORE-001");
  await page.getByLabel("Access key").fill(key);
  await page.getByRole("button", { name: "Sign in" }).click();
  await expect(page.getByRole("heading", { level: 1, name: "STORE-001" })).toBeVisible();
  await expect(page.getByRole("status")).toHaveText("Live", { timeout: 60_000 });
  const opened = Date.now();

  const seen: Record<string, number> = {};
  const poppedUp: string[] = [];
  const exportAlert = page.locator("li.alert").filter({ hasText: ALERTS[1][1] });
  let since: { text: string | null; at: number; exportShown: boolean } | null = null;
  for (const [rule, title] of ALERTS) {
    const item = page.locator("li.alert").filter({ hasText: title });
    await expect(item).toBeVisible({ timeout: 8 * 60_000 });
    seen[rule] = Date.now();
    await expect(item.getByText("New", { exact: true })).toBeVisible(); // it arrived while the page was open
    await expect(page.locator(".pop-ups .pop-up").filter({ hasText: title })).toBeVisible(); // and popped up in the corner
    poppedUp.push(rule);
    if (rule === "cooler_warm") {
      // What has happened since comes from the events, so an events ring re-reads the alerts: the
      // cooler back below its limit shows before the next alert (whose ring re-reads them too) exists.
      const line = item.locator("p.since");
      await expect(line).toContainText(/^Since then: Back below 5 °C at \d\d:\d\d UTC/, { timeout: 60_000 });
      since = { text: await line.textContent(), at: Date.now(), exportShown: (await exportAlert.count()) > 0 };
    }
  }
  const exportSince = await exportAlert.locator("p.since").count(); // the export never came: nothing since
  const news = await page.locator("li.alert .new").count(); // nothing marked seen, so the tab's title counts them all
  const title = await page.title();

  // The cooler chart (item 6b): COOLER-01's sentence shows its warm spell, and its line is drawn.
  const coolerSentence = page.locator("li.cooler").filter({ hasText: /^COOLER-01/ }).locator("p");
  await expect(coolerSentence).toContainText(/at or above 5 °C in \d+ five-minute blocks?/, { timeout: 60_000 });
  const coolerText = await coolerSentence.textContent();
  const linePoints = (await page.locator("li.cooler svg polyline.temperature").first().getAttribute("points"))?.split(" ").length ?? 0;

  // The data-health panel (item 6c): the till's line counts its files, and nothing is set aside.
  const tillLine = page.locator(".health .feeds li").filter({ hasText: /^Till exports:/ });
  await expect(tillLine).toContainText(/\d+ files read/, { timeout: 60_000 });
  const healthText = await page.locator(".health").textContent();

  // Sales per half hour (item 6d), growing as the exports arrive: once the 19:30 export is in, the
  // 19:00 export that never came shows as a half hour with no sales.
  const salesSentence = page.locator(".sales > p");
  await expect(salesSentence).toContainText("No sales arrived for 18:30–19:00 UTC", { timeout: 60_000 });
  const salesText = await salesSentence.textContent();
  const salesBars = await page.locator(".sales svg rect.sale").count();

  const other = await page.request.get("/api/stores/STORE-002/alerts"); // with this session's cookie
  const own = await page.request.get("/api/stores/STORE-001/alerts");
  const csp = await page.evaluate(() => window.cspViolations);
  const coolers = await page.request.get("/api/stores/STORE-001/coolers");
  const sales = await page.request.get("/api/stores/STORE-001/sales");
  const result = {
    opened, seen, since, exportSince, poppedUp, news, title, csp, refused, sockets, polled, other: other.status(), alertsBytes: (await own.body()).length,
    coolerText, linePoints, coolersBytes: (await coolers.body()).length, healthText,
    salesText, salesBars, salesBytes: (await sales.body()).length,
  };
  console.log(`DEMO_RESULT ${JSON.stringify(result)}`);

  expect(csp).toEqual([]);
  expect(refused).toEqual([]);
  expect(sockets.filter((s) => new URL(s.url).pathname === "/hub")).toHaveLength(1);
  expect(sockets[0]!.rings).toBeGreaterThanOrEqual(ALERTS.length);
  expect(linePoints).toBeGreaterThan(100); // a day's five-minute points, drawn
  expect(title).toBe(`(${news}) STORE-001 · StoreBridge`);

  // Last, the link cut for real (tools/demo_check.py asks for it): Kafka stopped, the agent's word
  // stops reaching the cloud, and the panel says so once it is three of its 5 s intervals late.
  if (process.env.DEMO_STOP_KAFKA === "1") {
    await expect(page.locator(".health .agent")).toHaveText(/^At the store: nothing waiting to be sent\./, { timeout: 60_000 });
    execFileSync("docker", ["compose", "-f", "compose.yaml", "-f", "compose.demo.yaml", "stop", "kafka"], { cwd: "../..", stdio: "ignore" });
    await page.waitForTimeout(20_000);
    await page.reload();
    await expect(page.locator(".health .agent.overdue")).toHaveText(/^Not heard from the store's agent since /, { timeout: 30_000 });
    console.log(`DEMO_QUIET ${JSON.stringify(await page.locator(".health .agent").textContent())}`);
  }
  expect(polled).toEqual([]);
  expect(other.status()).toBe(404);
});
