#!/usr/bin/env node
/**
 * postinstall: make sure dist/bin/<platform>/claude-app-server exists,
 * downloading it from this version's GitHub Release on first install.
 *
 * Skipped when:
 *   - `CLAUDE_APP_SERVER_SKIP_DOWNLOAD=1` is set,
 *   - running inside a source checkout (`crates/` next to package.json;
 *     use `npm run build` there),
 *   - the binary is already present.
 *
 * Safe to re-run by hand: `node <package root>/scripts/postinstall.mjs`.
 * The launcher prints that command if the binary is missing, which happens
 * when the package manager blocked install scripts or the download failed.
 *
 * Never fails the install: on error it prints a warning and exits 0.
 *
 * Network:
 *   - `CLAUDE_APP_SERVER_RELEASE_URL` overrides the download URL template
 *     (`{version}` and `{triple}` are substituted), e.g. for a mirror.
 *   - `HTTPS_PROXY` / `NO_PROXY` (or npm's `https-proxy` / `proxy` /
 *     `noproxy` config) are honoured on Node versions with built-in proxy
 *     support for `https.Agent` (`proxyEnv`, Node 22.21+ / 24.5+). Older Node
 *     versions ignore the proxy and connect directly.
 */

import {
  chmodSync,
  createWriteStream,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  renameSync,
  rmSync,
} from "node:fs";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";
import { platform, arch } from "node:os";
import { pipeline } from "node:stream/promises";
import { spawn } from "node:child_process";
import http from "node:http";
import https from "node:https";

const HERE = dirname(fileURLToPath(import.meta.url));
const PKG_ROOT = join(HERE, "..");
const SELF = join(PKG_ROOT, "scripts", "postinstall.mjs");

const DEFAULT_URL_TEMPLATE =
  "https://github.com/RenKoya1/claude-app-server/releases/download/v{version}/claude-app-server-{triple}.tar.gz";
const MAX_REDIRECTS = 5;
// Socket inactivity timeout: applies while connecting and between chunks.
const IDLE_TIMEOUT_MS = 60_000;

function platformTriple() {
  const p = platform();
  const a = arch();
  if (p === "darwin" && a === "arm64") return "darwin-arm64";
  if (p === "darwin" && a === "x64") return "darwin-x64";
  if (p === "linux" && a === "x64") return "linux-x64";
  if (p === "linux" && a === "arm64") return "linux-arm64";
  throw new Error(`unsupported platform ${p}-${a}`);
}

function proxyEnv() {
  const env = process.env;
  const out = {};
  const proxy = env.HTTPS_PROXY || env.https_proxy || env.npm_config_https_proxy || env.npm_config_proxy;
  if (proxy) out.HTTPS_PROXY = proxy;
  const httpProxy = env.HTTP_PROXY || env.http_proxy || env.npm_config_proxy;
  if (httpProxy) out.HTTP_PROXY = httpProxy;
  const noProxy = env.NO_PROXY || env.no_proxy || env.npm_config_noproxy;
  if (noProxy) out.NO_PROXY = noProxy;
  return out;
}

const agents = {};
function clientFor(url) {
  const protocol = new URL(url).protocol;
  if (protocol !== "https:" && protocol !== "http:") throw new Error(`unsupported URL protocol in ${url}`);
  const mod = protocol === "https:" ? https : http;
  // `proxyEnv` is ignored by Node versions without built-in proxy support.
  agents[protocol] ??= new mod.Agent({ proxyEnv: proxyEnv() });
  return { mod, agent: agents[protocol] };
}

/**
 * GET `url` into `dest`, following up to MAX_REDIRECTS redirects. The file is
 * only opened once the final 200 response arrives.
 */
function download(url, dest, redirectsLeft = MAX_REDIRECTS) {
  return new Promise((resolve, reject) => {
    const { mod, agent } = clientFor(url);
    const req = mod.get(url, { agent, headers: { "User-Agent": "claude-app-server-installer" } }, (res) => {
      const status = res.statusCode ?? 0;
      if (status >= 300 && status < 400 && res.headers.location) {
        res.resume();
        if (redirectsLeft <= 0) {
          reject(new Error(`too many redirects (last: ${url})`));
          return;
        }
        let next;
        try {
          next = new URL(res.headers.location, url).toString();
        } catch {
          reject(new Error(`invalid redirect location ${JSON.stringify(res.headers.location)} from ${url}`));
          return;
        }
        download(next, dest, redirectsLeft - 1).then(resolve, reject);
        return;
      }
      if (status !== 200) {
        res.resume();
        reject(new Error(`HTTP ${status} from ${url}`));
        return;
      }
      pipeline(res, createWriteStream(dest)).then(resolve, reject);
    });
    req.setTimeout(IDLE_TIMEOUT_MS, () => {
      req.destroy(new Error(`timed out (no data for ${IDLE_TIMEOUT_MS / 1000}s) from ${url}`));
    });
    req.on("error", reject);
  });
}

function extractTarGz(tarball, destDir) {
  return new Promise((resolve, reject) => {
    const child = spawn("tar", ["-xzf", tarball, "-C", destDir], { stdio: "inherit" });
    child.on("exit", (code) => (code === 0 ? resolve() : reject(new Error(`tar exited with ${code}`))));
    child.on("error", reject);
  });
}

function downloadUrl(triple) {
  const pkg = JSON.parse(readFileSync(join(PKG_ROOT, "package.json"), "utf8"));
  const tpl = process.env.CLAUDE_APP_SERVER_RELEASE_URL || DEFAULT_URL_TEMPLATE;
  return tpl.replaceAll("{version}", pkg.version).replaceAll("{triple}", triple);
}

async function installBinary(triple, url, binaryPath) {
  const binDir = join(PKG_ROOT, "dist", "bin");
  mkdirSync(binDir, { recursive: true });
  // Work inside dist/bin so the final rename stays on one filesystem (atomic)
  // and a partial download never sits at `binaryPath`.
  const work = mkdtempSync(join(binDir, `.download-${triple}-`));
  try {
    const tarball = join(work, "archive.tar.gz");
    console.log(`postinstall: downloading ${url}`);
    await download(url, tarball);
    const extractDir = join(work, "extract");
    mkdirSync(extractDir);
    await extractTarGz(tarball, extractDir);
    const extracted = join(extractDir, "claude-app-server");
    if (!existsSync(extracted)) throw new Error(`archive from ${url} does not contain claude-app-server`);
    chmodSync(extracted, 0o755);
    mkdirSync(dirname(binaryPath), { recursive: true });
    renameSync(extracted, binaryPath);
  } finally {
    rmSync(work, { recursive: true, force: true });
  }
}

async function main() {
  if (process.env.CLAUDE_APP_SERVER_SKIP_DOWNLOAD === "1") {
    console.log("postinstall: binary download skipped (CLAUDE_APP_SERVER_SKIP_DOWNLOAD=1)");
    return;
  }
  if (existsSync(join(PKG_ROOT, "crates"))) {
    console.log("postinstall: source checkout detected; skipping binary download (run `npm run build`)");
    return;
  }

  let triple;
  try {
    triple = platformTriple();
  } catch (e) {
    console.warn(`postinstall: ${e.message}; binary download skipped.`);
    return;
  }

  const binaryPath = join(PKG_ROOT, "dist", "bin", triple, "claude-app-server");
  if (existsSync(binaryPath)) {
    console.log(`postinstall: binary already present at ${binaryPath}`);
    return;
  }

  const url = downloadUrl(triple);
  try {
    await installBinary(triple, url, binaryPath);
    console.log(`postinstall: installed ${binaryPath}`);
  } catch (e) {
    console.warn(
      [
        `postinstall: WARNING: could not install the claude-app-server binary for ${triple}.`,
        `  ${e.message}`,
        `  claude-app-server will not start until the binary is present. To retry:`,
        `    node "${SELF}"`,
        `  Behind a proxy: set HTTPS_PROXY (needs Node 22.21+ / 24.5+), or point`,
        `  CLAUDE_APP_SERVER_RELEASE_URL at a mirror ({version} and {triple} are substituted).`,
        `  Manual install: download ${url}`,
        `  and extract it into ${dirname(binaryPath)}/ (chmod +x claude-app-server).`,
      ].join("\n"),
    );
  }
}

main().catch((e) => {
  // Never fail the install; the launcher explains how to recover.
  console.warn(`postinstall: unexpected error: ${e?.stack ?? e}`);
});
