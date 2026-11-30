import { defineConfig } from "@playwright/test";

// The real-browser check, run by tools/demo_check.py once the demo is up. Google Chrome as installed
// on this machine and on CI's (channel "chrome"), so no browser is downloaded.
export default defineConfig({
  testDir: "e2e",
  timeout: 10 * 60_000,
  retries: 0,
  workers: 1,
  reporter: [["list"]],
  use: {
    baseURL: process.env.DASHBOARD_URL ?? "http://127.0.0.1:8080",
    channel: "chrome",
    headless: true,
  },
});
