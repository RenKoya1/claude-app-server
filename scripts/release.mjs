#!/usr/bin/env node
/**
 * One-command release driver.
 *
 *   npm run release           # interactive (defaults to patch)
 *   npm run release patch     # bump 0.1.0 -> 0.1.1
 *   npm run release minor     # bump 0.1.0 -> 0.2.0
 *   npm run release major     # bump 0.1.0 -> 1.0.0
 *
 * What it does locally:
 *   1. Verify the working tree is clean and on `main`.
 *   2. Precheck (CLAUDE.md hard rule): `cargo check --workspace`,
 *      `cargo test --workspace`,
 *      scripts/build-local.sh (npm ci + tsc + cargo build + stage), sidecar
 *      typecheck + tests, a smoke test that runs a real turn against the
 *      freshly built launcher, and the npm pack content/size check.
 *   3. Verify the tree is still clean and `gh` is authenticated.
 *   4. `npm version <bump>` — bumps package.json and creates a git tag.
 *   5. Push the branch + tag to origin.
 *
 * After the tag lands on GitHub, `.github/workflows/release.yml` takes over:
 *   - cross-builds the Rust binary for every supported platform,
 *   - compiles `dist/sidecar` once from the TS source,
 *   - installs the packed tarball on linux-x64 / linux-arm64 / darwin-arm64
 *     and runs a turn against it (verify-package),
 *   - publishes `@renkoya1/claude-app-server` to npm and creates the GH
 *     Release with the platform tarballs attached.
 *
 * Flags:
 *   --dry-run     run every check, then stop before `npm version`.
 *   --skip-smoke  skip the live-turn smoke test (emergency hotfix only;
 *                 violates the CLAUDE.md hard rule).
 *
 * If you want to publish strictly from this machine (no CI), use
 *   --local
 * which builds only the current platform, then `npm publish` directly.
 * That ships a single-platform package; useful for dogfooding only.
 */

import { spawnSync } from "node:child_process";
import { mkdirSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import {
  NATIVE_CLI_FAILURE_MARKERS,
  agentMessageTexts,
  dumpOutput,
  errorResponses,
  startServer,
} from "./smoke-driver.mjs";

const HERE = dirname(fileURLToPath(import.meta.url));
const PKG_ROOT = join(HERE, "..");

function run(cmd, args, opts = {}) {
  const r = spawnSync(cmd, args, { stdio: "inherit", cwd: PKG_ROOT, ...opts });
  if (r.status !== 0) {
    throw new Error(`command failed: ${cmd} ${args.join(" ")} (exit ${r.status})`);
  }
}

function runCapture(cmd, args, opts = {}) {
  const r = spawnSync(cmd, args, { cwd: PKG_ROOT, encoding: "utf8", ...opts });
  return { status: r.status, stdout: (r.stdout ?? "").trim(), stderr: (r.stderr ?? "").trim() };
}

function bail(msg) {
  process.stderr.write(`release: ${msg}\n`);
  process.exit(1);
}

const RELEASE_BRANCH = "main";
const SMOKE_MODEL = "claude-haiku-5-5";
const SMOKE_TURN_TIMEOUT_MS = 120_000;

function ensureCleanGit(when = "") {
  const status = runCapture("git", ["status", "--porcelain"]);
  if (status.status !== 0) bail("git status failed; is this a git repo?");
  if (status.stdout) {
    bail(`working tree is not clean${when ? ` ${when}` : ""}:\n${status.stdout}\n  commit or stash first.`);
  }
}

function currentBranch() {
  const r = runCapture("git", ["rev-parse", "--abbrev-ref", "HEAD"]);
  if (r.status !== 0) bail("could not read current git branch");
  return r.stdout;
}

function ensureGhAuth() {
  const r = runCapture("gh", ["auth", "status"]);
  if (r.status !== 0) bail("gh CLI is not authenticated; run `gh auth login` first.");
}

function ensureNpmAuthForLocalPublish() {
  const r = runCapture("npm", ["whoami"]);
  if (r.status !== 0) bail("npm is not logged in; run `npm login` before --local.");
}

function readPkg() {
  return JSON.parse(readFileSync(join(PKG_ROOT, "package.json"), "utf8"));
}

function parseArgs(argv) {
  const args = { bump: "patch", local: false, dryRun: false, skipSmoke: false };
  for (const arg of argv) {
    if (arg === "patch" || arg === "minor" || arg === "major") args.bump = arg;
    else if (arg === "--local") args.local = true;
    else if (arg === "--dry-run") args.dryRun = true;
    else if (arg === "--skip-smoke") args.skipSmoke = true;
    else if (arg === "--help" || arg === "-h") {
      const src = readFileSync(fileURLToPath(import.meta.url), "utf8");
      console.log(src.slice(0, src.indexOf("*/") + 2));
      process.exit(0);
    } else if (/^v?\d+\.\d+\.\d+/.test(arg)) {
      args.bump = arg.replace(/^v/, "");
    } else {
      bail(`unknown argument: ${arg}`);
    }
  }
  return args;
}

function precheck() {
  console.log("release: cargo check --workspace");
  run("cargo", ["check", "--workspace"]);

  console.log("release: cargo test --workspace");
  run("cargo", ["test", "--workspace"]);

  console.log("release: building local artifacts (npm ci + tsc + cargo + stage)");
  run("./scripts/build-local.sh", []);

  console.log("release: sidecar typecheck + tests");
  run("npm", ["run", "typecheck"]);
  run("npm", ["run", "test:sidecar"]);
}

async function ensureSmokeTestPasses() {
  console.log(`release: smoke test against the freshly-built launcher (real turn, model ${SMOKE_MODEL})`);
  const tmp = mkdtempSync(join(tmpdir(), "cas-release-smoke-"));
  const fsDir = join(tmp, "fs");
  const sessions = join(tmp, "sessions");
  const cwd = join(tmp, "cwd");
  mkdirSync(sessions);
  mkdirSync(cwd);

  // Real credentials (claude login / ANTHROPIC_API_KEY) are used on purpose:
  // the turn must succeed. Rollouts go to a temp dir, and
  // CLAUDE_CODE_EXECUTABLE is dropped so the SDK has to resolve its own
  // platform binary.
  const env = { ...process.env, CLAUDE_APP_SERVER_SESSIONS_DIR: sessions };
  delete env.CLAUDE_CODE_EXECUTABLE;

  const server = startServer({
    command: process.execPath,
    args: [join(PKG_ROOT, "bin", "launcher.mjs")],
    env,
    cwd,
    failMarkers: NATIVE_CLI_FAILURE_MARKERS,
  });

  const expectResult = async (method, params, opts) => {
    const res = await server.request(method, params, opts);
    if (res.error !== undefined || res.result === undefined) {
      throw new Error(`${method} did not return a result: ${JSON.stringify(res)}`);
    }
    return res.result;
  };

  let failure = null;
  try {
    await expectResult("initialize", { clientInfo: { name: "release-smoke", version: "0.0.0" } });
    server.notify("initialized");
    await expectResult("config/read");
    await expectResult("fs/createDirectory", { path: fsDir });
    await expectResult("fs/writeFile", { path: join(fsDir, "x"), dataBase64: "b2s=" });
    const read = await expectResult("fs/readFile", { path: join(fsDir, "x") });
    if (read.dataBase64 !== "b2s=") throw new Error(`fs/readFile returned ${JSON.stringify(read)}`);
    await expectResult("command/exec", { command: ["echo", "ok"] });

    const started = await expectResult("thread/start", { model: SMOKE_MODEL, cwd });
    const threadId = started.thread?.id;
    if (!threadId) throw new Error(`thread/start returned no thread id: ${JSON.stringify(started)}`);
    await server.waitFor((m) => m.method === "thread/started" && m.params?.thread?.id === threadId, {
      label: "thread/started",
    });

    const turn = await expectResult("turn/start", {
      threadId,
      input: [{ type: "text", text: "Reply with the single word OK." }],
    });
    const turnId = turn.turn?.id;
    const completed = await server.waitFor(
      (m) =>
        m.method === "turn/completed" &&
        m.params?.threadId === threadId &&
        (!turnId || m.params?.turn?.id === turnId),
      { timeoutMs: SMOKE_TURN_TIMEOUT_MS, label: "turn/completed" },
    );
    const status = completed.params.turn?.status;
    if (status !== "completed") {
      throw new Error(`turn finished with status ${status}${completed.params.turn?.error ? `: ${completed.params.turn.error}` : ""}`);
    }
    const texts = agentMessageTexts(server.messages, completed);
    if (texts.length === 0) throw new Error("turn completed without an agent message");
    console.log(`release: smoke turn replied ${JSON.stringify(texts.join("\n"))}`);

    await expectResult("thread/loaded/list");
    await expectResult("fs/remove", { path: fsDir });

    const errs = errorResponses(server.messages);
    if (errs.length > 0) throw new Error(`JSON-RPC error response(s): ${JSON.stringify(errs)}`);
  } catch (e) {
    failure = e;
  }

  const exit = failure ? await server.kill() : await server.close();
  rmSync(tmp, { recursive: true, force: true });
  if (!failure && exit.code !== 0) failure = new Error(`launcher exited with code=${exit.code} signal=${exit.signal}`);
  if (failure) {
    dumpOutput(server, { log: (l) => process.stderr.write(`${l}\n`) });
    bail(`smoke test failed: ${failure.message}`);
  }
  console.log("release: smoke test passed (all requests returned results, turn completed)");
}

function ensurePackageContents() {
  console.log("release: checking npm pack contents and size budget");
  run("node", ["scripts/check-pack.mjs"]);
}

function warnSkipSmoke() {
  const bar = "!".repeat(72);
  process.stderr.write(
    [
      bar,
      "release: --skip-smoke: NOT running the live-turn smoke test.",
      "release: This bypasses the CLAUDE.md hard rule. Use only for an emergency",
      "release: hotfix, and run the smoke test by hand before announcing.",
      bar,
      "",
    ].join("\n"),
  );
}

async function main() {
  const args = parseArgs(process.argv.slice(2));
  const pkg = readPkg();

  console.log(`release: package ${pkg.name}@${pkg.version}`);
  console.log(`release: bump=${args.bump} local=${args.local} dryRun=${args.dryRun}`);

  ensureCleanGit();
  const branch = currentBranch();
  console.log(`release: on branch ${branch}`);
  if (branch !== RELEASE_BRANCH) {
    bail(`releases are cut from ${RELEASE_BRANCH} only (CLAUDE.md); current branch is ${branch}.`);
  }

  // CLAUDE.md hard rule: never publish without the full precheck.
  precheck();
  if (args.skipSmoke) {
    warnSkipSmoke();
  } else {
    await ensureSmokeTestPasses();
  }
  ensurePackageContents();
  // build-local.sh must not dirty the tree, or `npm version` below refuses.
  ensureCleanGit("after the precheck build");

  if (args.local) {
    ensureNpmAuthForLocalPublish();
    console.log("release: --local; building current platform and publishing from here.");
    if (args.dryRun) {
      console.log("release: dry-run, skipping build + publish.");
      return;
    }
    // Bump version (creates a tag).
    run("npm", ["version", args.bump, "-m", `chore(release): %s`]);
    // Build local artifacts.
    run("./scripts/build-local.sh", []);
    // Publish to npm.
    run("npm", ["publish"]);
    // Push the tag.
    run("git", ["push", "--follow-tags"]);
    console.log("release: done (local).");
    return;
  }

  ensureGhAuth();

  if (args.dryRun) {
    console.log("release: dry-run; would run:");
    console.log(`  npm version ${args.bump} -m "chore(release): %s"`);
    console.log("  git push --follow-tags");
    console.log("  (then GitHub Actions builds + publishes)");
    return;
  }

  // Make sure CI will not fight us: refuse if a tag for the next version already exists.
  // (npm version will fail later anyway, but the error is clearer here.)

  console.log("release: bumping version and tagging");
  run("npm", ["version", args.bump, "-m", `chore(release): %s`]);

  const bumped = readPkg();
  const tag = `v${bumped.version}`;
  console.log(`release: pushing branch ${branch} + tag ${tag}`);
  run("git", ["push", "--follow-tags"]);

  console.log(
    `release: tag pushed. GitHub Actions will build all platforms and publish ${bumped.name}@${bumped.version} to npm.`,
  );
  console.log(`release: follow progress at https://github.com/RenKoya1/claude-app-server/actions`);
}

main().catch((e) => {
  bail(e.message);
});
