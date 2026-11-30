import react from "@vitejs/plugin-react";
import { defineConfig } from "vitest/config";

// The page is served by `CloudService serve` from its own origin (ADR 016): built into its wwwroot.
// In development Vite forwards the API and the hub to a local `serve`, keeping the browser's Host,
// so the server's Origin check sees one site there too. Run serve on this address for `npm run dev`
// (ASPNETCORE_URLS=http://127.0.0.1:5080, with AllowInsecureHttp for plain HTTP; CLAUDE.md, Commands).
const serve = "http://127.0.0.1:5080";

export default defineConfig({
  plugins: [react()],
  build: {
    outDir: "../CloudService/wwwroot",
    emptyOutDir: true,
    sourcemap: false, // no source maps in what ships (CLAUDE.md security checklist); scripts/check-build.mjs checks
  },
  server: {
    proxy: {
      "/api": { target: serve },
      "/hub": { target: serve, ws: true },
    },
  },
  test: {
    environment: "jsdom",
    include: ["src/**/*.test.{ts,tsx,mjs}"],
    // Not UTC, so a test that expects UTC times fails if the page ever shows the machine's own zone
    // (CI's machines run in UTC, where that mistake would pass).
    env: { TZ: "Asia/Kolkata" },
  },
});
