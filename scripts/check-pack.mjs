#!/usr/bin/env node
/**
 * Check what `npm pack` would publish: required files present, nothing that
 * must not ship (node_modules, tests, sourcemaps, Rust binaries), and the
 * tarball within its size budget. Used by scripts/release.mjs and the
 * release workflow; not shipped in the npm package.
 *
 * The Agent SDK (and its per-platform native CLI) is a regular dependency
 * installed on the user's machine, and the Rust binary is downloaded by
 * postinstall, so the tarball itself is only the launcher, the compiled
 * sidecar JS and docs: a few tens of kB. The caps are deliberately tight so a
 * regression that re-bundles node_modules fails loudly.
 */

import { spawnSync } from "node:child_process";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const PKG_ROOT = join(dirname(fileURLToPath(import.meta.url)), "..");

const TARBALL_CAP = 1 * 1024 * 1024;
const UNPACKED_CAP = 3 * 1024 * 1024;

const REQUIRED = [
  "package.json",
  "README.md",
  "LICENSE",
  "bin/launcher.mjs",
  "scripts/postinstall.mjs",
  "dist/sidecar/index.js",
];

const FORBIDDEN = [
  [/(^|\/)node_modules\//, "node_modules (the SDK must be installed as a dependency, not bundled)"],
  [/\.test\.[cm]?js$/, "test file"],
  [/\.map$/, "sourcemap (points at sidecar/src, which is not shipped)"],
  [/^dist\/bin\//, "Rust binary (downloaded by postinstall from GitHub Releases)"],
  [/\.tgz$/, "tarball"],
];

const r = spawnSync("npm", ["pack", "--dry-run", "--json"], { cwd: PKG_ROOT, encoding: "utf8" });
if (r.status !== 0) {
  console.error(`check-pack: npm pack --dry-run failed:\n${r.stderr}`);
  process.exit(1);
}

let pack;
try {
  const parsed = JSON.parse(r.stdout);
  pack = Array.isArray(parsed) ? parsed[0] : parsed;
} catch (e) {
  console.error(`check-pack: could not parse npm pack output: ${e.message}\n${r.stdout}`);
  process.exit(1);
}

const files = (pack.files ?? []).map((f) => f.path);
const kb = (n) => `${(n / 1024).toFixed(1)} kB`;

console.log(`check-pack: ${pack.name}@${pack.version}: ${files.length} files, ${kb(pack.size)} tarball, ${kb(pack.unpackedSize)} unpacked`);
for (const f of pack.files ?? []) console.log(`  ${kb(f.size).padStart(10)}  ${f.path}`);

const problems = [];
for (const req of REQUIRED) {
  if (!files.includes(req)) problems.push(`missing required file ${req}`);
}
for (const f of files) {
  for (const [re, why] of FORBIDDEN) {
    if (re.test(f)) problems.push(`must not ship ${f}: ${why}`);
  }
}
if (pack.size > TARBALL_CAP) problems.push(`tarball ${kb(pack.size)} exceeds cap ${kb(TARBALL_CAP)}`);
if (pack.unpackedSize > UNPACKED_CAP) problems.push(`unpacked ${kb(pack.unpackedSize)} exceeds cap ${kb(UNPACKED_CAP)}`);

if (problems.length > 0) {
  console.error(`check-pack: FAIL\n  ${problems.join("\n  ")}`);
  process.exit(1);
}
console.log("check-pack: OK");
