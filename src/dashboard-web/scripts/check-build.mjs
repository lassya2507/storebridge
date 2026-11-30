// After `vite build`: what ships has no source maps (no .map file, no sourceMappingURL comment) and has a page.
// Usage: node scripts/check-build.mjs [folder]   (default: the build's output, ../CloudService/wwwroot)
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";

const out = process.argv[2] ?? new URL("../../CloudService/wwwroot/", import.meta.url).pathname;
const files = readdirSync(out, { recursive: true }).map((f) => join(out, f)).filter((f) => statSync(f).isFile());
const problems = [
  ...files.filter((f) => f.endsWith(".map")).map((f) => `a source map: ${f}`),
  ...files.filter((f) => /\.(js|css)$/.test(f) && readFileSync(f, "utf8").includes("sourceMappingURL")).map((f) => `a source map link in ${f}`),
  ...(files.some((f) => f.endsWith("index.html")) ? [] : ["no index.html"]),
];
if (problems.length) {
  console.error(`check-build: ${problems.join("; ")}`);
  process.exit(1);
}
const bytes = files.reduce((n, f) => n + statSync(f).size, 0);
console.log(`check-build: ${files.length} files, ${(bytes / 1024).toFixed(1)} KiB, no source maps`);
