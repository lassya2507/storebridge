// @vitest-environment node
// Plain JavaScript, like the script it tests (no Node types needed). The guard on what ships, seen failing: a source map, or a link to one, stops the build.
import { execFileSync } from "node:child_process";
import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it } from "vitest";

const script = new URL("../scripts/check-build.mjs", import.meta.url).pathname;

function built(files) {
  const dir = mkdtempSync(join(tmpdir(), "check-build-"));
  for (const [name, text] of Object.entries(files)) {
    mkdirSync(join(dir, name, ".."), { recursive: true });
    writeFileSync(join(dir, name), text);
  }
  return dir;
}

function check(dir) {
  try {
    return { ok: true, out: execFileSync("node", [script, dir], { encoding: "utf8", stdio: "pipe" }) };
  } catch (e) {
    return { ok: false, out: String(e.stderr) };
  }
}

const page = { "index.html": "<!doctype html>", "assets/index-1.js": "console.log(1);", "assets/index-1.css": "body{}" };

it("passes a build with a page and no source maps", () => {
  expect(check(built(page))).toMatchObject({ ok: true });
});

it.each([
  ["a .map file", { ...page, "assets/index-1.js.map": "{}" }, "a source map"],
  ["a link to a map in a script", { ...page, "assets/index-1.js": "x\n//# sourceMappingURL=index-1.js.map" }, "a source map link"],
  ["a link to a map in a stylesheet", { ...page, "assets/index-1.css": "/*# sourceMappingURL=a.css.map */" }, "a source map link"],
  ["no page", { "assets/index-1.js": "x" }, "no index.html"],
])("fails a build with %s", (_, files, reason) => {
  const r = check(built(files));
  expect(r.ok).toBe(false);
  expect(r.out).toContain(reason);
});
