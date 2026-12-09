#!/usr/bin/env node
/**
 * Entry point for `npx claude-app-server` / `claude-app-server`.
 *
 * Locates the bundled Rust binary and TypeScript sidecar, then execs the
 * Rust binary with `CLAUDE_APP_SERVER_SIDECAR` pointing at the sidecar so
 * it can spawn it on demand.
 */

import { spawn, spawnSync } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { delimiter, dirname, join } from "node:path";
import { platform, arch, constants as osConstants } from "node:os";

const HERE = dirname(fileURLToPath(import.meta.url));
const PKG_ROOT = join(HERE, "..");

function platformTriple() {
  const p = platform();
  const a = arch();
  if (p === "darwin" && a === "arm64") return "darwin-arm64";
  if (p === "darwin" && a === "x64") return "darwin-x64";
  if (p === "linux" && a === "x64") return "linux-x64";
  if (p === "linux" && a === "arm64") return "linux-arm64";
  if (p === "win32" && a === "x64") return "win32-x64";
  throw new Error(`unsupported platform ${p}-${a}`);
}

function findBinary() {
  const triple = platformTriple();
  const ext = platform() === "win32" ? ".exe" : "";
  const candidates = [
    join(PKG_ROOT, "dist", "bin", triple, `claude-app-server${ext}`),
    join(PKG_ROOT, "target", "release", `claude-app-server${ext}`),
  ];
  for (const c of candidates) {
    if (existsSync(c)) return c;
  }
  const postinstall = join(PKG_ROOT, "scripts", "postinstall.mjs");
  throw new Error(
    `claude-app-server binary not found. Tried:\n  ${candidates.join("\n  ")}\n` +
      `The platform binary is downloaded from GitHub Releases by the package's postinstall script.\n` +
      `It was skipped or failed if install scripts were blocked (pnpm >= 10, npm allowScripts /\n` +
      `--ignore-scripts), if CLAUDE_APP_SERVER_SKIP_DOWNLOAD=1 was set, or if the download failed.\n` +
      `Fix: run the download now (network access to github.com required):\n` +
      `  node "${postinstall}"\n` +
      `Behind a mirror, set CLAUDE_APP_SERVER_RELEASE_URL first. From a source checkout, run \`npm run build\` instead.`,
  );
}

function findSidecar() {
  const candidates = [
    join(PKG_ROOT, "dist", "sidecar", "index.js"),
    join(PKG_ROOT, "sidecar", "dist", "index.js"),
  ];
  for (const c of candidates) {
    if (existsSync(c)) return c;
  }
  throw new Error(
    `sidecar not found. Tried:\n  ${candidates.join("\n  ")}\n` +
      `Run \`npm run build\` from the package root.`,
  );
}

/**
 * The binary normally arrives with postinstall, but package managers that
 * block install scripts (pnpm >= 10, npm allowScripts / --ignore-scripts)
 * skip it. Run the same download once on first start instead. Its output
 * goes to stderr: stdout is the JSON-RPC channel.
 */
function downloadMissingBinary() {
  if (process.env.CLAUDE_APP_SERVER_SKIP_DOWNLOAD === "1") return;
  if (existsSync(join(PKG_ROOT, "crates"))) return; // source checkout: `npm run build`
  const postinstall = join(PKG_ROOT, "scripts", "postinstall.mjs");
  if (!existsSync(postinstall)) return;
  process.stderr.write("launcher: claude-app-server binary missing; downloading it now\n");
  spawnSync(process.execPath, [postinstall], { stdio: ["ignore", 2, 2] });
}

function findBinaryOrDownload() {
  try {
    return findBinary();
  } catch {
    downloadMissingBinary();
    return findBinary();
  }
}

function main() {
  let binary;
  let sidecar;
  try {
    binary = findBinaryOrDownload();
    sidecar = findSidecar();
  } catch (e) {
    process.stderr.write(`${e.message}\n`);
    process.exit(127);
  }

  // The Rust binary spawns the sidecar as `node <sidecar>`. Put the node that
  // is running this launcher first on PATH so that works even when the host
  // started us with an absolute node path and no node on PATH (GUI apps,
  // launchd, systemd units).
  const nodeDir = dirname(process.execPath);
  let version = "";
  try {
    version = JSON.parse(readFileSync(join(PKG_ROOT, "package.json"), "utf8")).version ?? "";
  } catch {
    // Reported in `initialize` only; the crate version is the fallback.
  }
  const env = {
    ...process.env,
    CLAUDE_APP_SERVER_VERSION: version,
    PATH: process.env.PATH ? `${nodeDir}${delimiter}${process.env.PATH}` : nodeDir,
    CLAUDE_APP_SERVER_SIDECAR: sidecar,
  };
  const child = spawn(binary, process.argv.slice(2), {
    stdio: "inherit",
    env,
  });
  child.on("exit", (code, signal) => {
    if (signal) {
      // Shell convention: 128 + signal number. Re-raising the signal here
      // would only hit our own forwarding handler below and exit 0.
      process.exit(128 + (osConstants.signals[signal] ?? 0));
    }
    process.exit(code ?? 0);
  });
  child.on("error", (err) => {
    process.stderr.write(`launcher: failed to spawn ${binary}: ${err.message}\n`);
    process.exit(126);
  });

  // Forward signals so SIGINT/SIGTERM stop the child cleanly.
  for (const sig of ["SIGINT", "SIGTERM", "SIGHUP"]) {
    process.on(sig, () => {
      child.kill(sig);
    });
  }
}

main();
