/**
 * Minimal interactive JSON-RPC driver for the claude-app-server launcher.
 *
 * Shared by scripts/release.mjs (pre-release smoke test) and
 * scripts/verify-package.mjs (CI install verification). Not shipped in the
 * npm package.
 *
 * Spawns the server, parses every stdout line as JSON, and lets callers
 * `request()` / `notify()` / `waitFor()` against the live process. Any line
 * on stdout or stderr containing one of `failMarkers` aborts every pending
 * wait immediately, so a broken install fails fast instead of hanging until
 * the timeout.
 */

import { spawn } from "node:child_process";
import { createInterface } from "node:readline";

/**
 * Output that means the platform-specific Claude CLI could not be spawned.
 * "failed to launch" is what SDK 0.3 reports when the binary exists but is
 * not executable (the 0644 mode upload-artifact leaves behind).
 */
export const NATIVE_CLI_FAILURE_MARKERS = ["Native CLI binary", "EACCES", "not found at", "failed to launch"];

/** Auth-related env vars scrubbed when a run must not use real credentials. */
export const AUTH_ENV_VARS = [
  "ANTHROPIC_API_KEY",
  "ANTHROPIC_AUTH_TOKEN",
  "ANTHROPIC_BASE_URL",
  "CLAUDE_CODE_OAUTH_TOKEN",
  "CLAUDE_CODE_USE_BEDROCK",
  "CLAUDE_CODE_USE_VERTEX",
  "CLAUDE_CODE_USE_FOUNDRY",
];

export function startServer({ command, args = [], env, cwd, failMarkers = [] }) {
  const child = spawn(command, args, { cwd, env, stdio: ["pipe", "pipe", "pipe"] });

  const messages = [];
  const stdoutLines = [];
  const stderrLines = [];
  const waiters = new Set();
  let fatal = null;
  let nextId = 1;

  function failAll(err) {
    if (!fatal) fatal = err;
    for (const w of waiters) w.reject(fatal);
    waiters.clear();
  }

  function checkMarkers(line, stream) {
    for (const marker of failMarkers) {
      if (line.includes(marker)) {
        failAll(new Error(`found failure marker ${JSON.stringify(marker)} on ${stream}: ${line}`));
        return;
      }
    }
  }

  createInterface({ input: child.stdout }).on("line", (line) => {
    stdoutLines.push(line);
    checkMarkers(line, "stdout");
    let msg;
    try {
      msg = JSON.parse(line);
    } catch {
      return;
    }
    messages.push(msg);
    for (const w of [...waiters]) {
      if (w.predicate(msg)) {
        waiters.delete(w);
        w.resolve(msg);
      }
    }
  });
  createInterface({ input: child.stderr }).on("line", (line) => {
    stderrLines.push(line);
    checkMarkers(line, "stderr");
  });

  const exited = new Promise((resolve) => {
    child.on("close", (code, signal) => {
      failAll(new Error(`server exited before the expected message (code=${code} signal=${signal})`));
      resolve({ code, signal });
    });
  });
  child.on("error", (err) => failAll(new Error(`failed to spawn ${command}: ${err.message}`)));
  // Writes after the child died would otherwise crash the driver with EPIPE.
  child.stdin.on("error", () => {});

  function send(obj) {
    child.stdin.write(`${JSON.stringify(obj)}\n`);
  }

  function waitFor(predicate, { timeoutMs = 30_000, label = "message" } = {}) {
    const hit = messages.find(predicate);
    if (hit) return Promise.resolve(hit);
    if (fatal) return Promise.reject(fatal);
    return new Promise((resolve, reject) => {
      const w = { predicate, resolve: done(resolve), reject: done(reject) };
      const timer = setTimeout(() => {
        waiters.delete(w);
        reject(new Error(`timed out after ${timeoutMs / 1000}s waiting for ${label}`));
      }, timeoutMs);
      function done(fn) {
        return (v) => {
          clearTimeout(timer);
          fn(v);
        };
      }
      waiters.add(w);
    });
  }

  function request(method, params, opts = {}) {
    const id = nextId++;
    const msg = { id, method };
    if (params !== undefined) msg.params = params;
    send(msg);
    return waitFor((m) => m.id === id && m.method === undefined, { label: `response to ${method} (id=${id})`, ...opts });
  }

  function notify(method, params = {}) {
    send({ method, params });
  }

  function withTimeout(promise, ms) {
    let timer;
    const timeout = new Promise((resolve) => {
      timer = setTimeout(() => resolve(null), ms);
    });
    return Promise.race([promise, timeout]).finally(() => clearTimeout(timer));
  }

  // After SIGKILL, give up waiting even if a grandchild keeps our stdio
  // pipes open (which would delay "close" indefinitely).
  async function forceKill(graceMs) {
    child.kill("SIGKILL");
    return (
      (await withTimeout(exited, graceMs)) ?? {
        code: child.exitCode,
        signal: child.signalCode ?? "SIGKILL",
        unresponsive: true,
      }
    );
  }

  /** Close stdin and wait for a clean exit; SIGKILL after `timeoutMs`. */
  async function close({ timeoutMs = 15_000 } = {}) {
    child.stdin.end();
    return (await withTimeout(exited, timeoutMs)) ?? forceKill(5_000);
  }

  /**
   * Stop the server after a failure: SIGTERM first (the launcher forwards it
   * to the Rust binary, which tears down the sidecar and the Claude CLI),
   * SIGKILL after `graceMs`. Always resolves within ~2 x graceMs.
   */
  async function kill({ graceMs = 5_000 } = {}) {
    child.stdin.end();
    if (child.exitCode === null && child.signalCode === null) child.kill("SIGTERM");
    return (await withTimeout(exited, graceMs)) ?? forceKill(graceMs);
  }

  return { child, messages, stdoutLines, stderrLines, send, request, notify, waitFor, close, kill };
}

/** JSON-RPC responses (not notifications / server requests) carrying `error`. */
export function errorResponses(messages) {
  return messages.filter((m) => m.method === undefined && m.error !== undefined);
}

/** Agent message texts seen in `item/completed` notifications or the completed turn. */
export function agentMessageTexts(messages, turnCompleted) {
  const fromTurn = (turnCompleted?.params?.turn?.items ?? [])
    .filter((item) => item?.type === "agentMessage")
    .map((item) => item.text ?? "");
  const fromItems = messages
    .filter((m) => m.method === "item/completed" && m.params?.item?.type === "agentMessage")
    .map((m) => m.params.item.text ?? "");
  return (fromTurn.length > 0 ? fromTurn : fromItems).filter((t) => t.trim() !== "");
}

/**
 * Evidence that the Claude CLI process actually started: its init handshake
 * (`thread/session/init`, carries `claudeCodeVersion`) or any agent message.
 * A turn can reach `turn/completed` (status failed) without either when the
 * CLI never launched, so `turn/completed` alone proves nothing.
 */
export function cliStarted(messages, turnCompleted) {
  const init = messages.find((m) => m.method === "thread/session/init");
  if (init) return `thread/session/init (claudeCodeVersion=${init.params?.claudeCodeVersion ?? "?"})`;
  const texts = agentMessageTexts(messages, turnCompleted);
  if (texts.length > 0) return `agent message ${JSON.stringify(texts[0])}`;
  return null;
}

/** Print server output for diagnosis, dropping streaming deltas. */
export function dumpOutput(server, { maxLineLength = 2000, log = console.log } = {}) {
  log("----- server stdout (deltas omitted) -----");
  for (const line of server.stdoutLines) {
    if (line.includes('"item/agentMessage/delta"') || line.includes('"item/reasoning/')) continue;
    log(line.length > maxLineLength ? `${line.slice(0, maxLineLength)}... (${line.length} chars)` : line);
  }
  log("----- server stderr -----");
  for (const line of server.stderrLines.slice(-200)) log(line);
  log("-----");
}
