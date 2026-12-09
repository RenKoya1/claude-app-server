#!/usr/bin/env node
/**
 * Verify an installed @renkoya1/claude-app-server package can actually run a
 * turn, i.e. that the platform-specific Claude CLI from the Agent SDK's
 * optionalDependencies was installed and spawns. Used by the `verify-package`
 * job in .github/workflows/release.yml; not shipped in the npm package.
 *
 *   node scripts/verify-package.mjs --launcher <installed launcher> [--real]
 *        [--model <id>] [--timeout <seconds>]
 *
 * `--launcher` is either the installed `bin/launcher.mjs` or the
 * `node_modules/.bin/claude-app-server` shim.
 *
 * Default (CI) mode: runs with a dummy ANTHROPIC_API_KEY and isolated
 * CLAUDE_CONFIG_DIR / CLAUDE_HOME / CLAUDE_APP_SERVER_SESSIONS_DIR temp dirs.
 * PASS = a `turn/completed` arrives and the Claude CLI demonstrably started
 * (`thread/session/init` or an agent message). An auth/API error inside the
 * turn is expected: it proves the CLI spawned and talked to the API.
 * FAIL = no `turn/completed` within the timeout, no evidence the CLI started,
 * or output mentions "Native CLI binary", "EACCES", "not found at" or
 * "failed to launch".
 *
 * `--real`: keeps the caller's credentials and Claude config (e.g. a
 * `claude login` on a dev machine) and additionally requires the turn to
 * complete successfully with a non-empty agent message. Rollouts still go to
 * a temp CLAUDE_APP_SERVER_SESSIONS_DIR.
 *
 * In both modes CLAUDE_CODE_EXECUTABLE is removed from the environment so the
 * SDK has to resolve its bundled platform binary.
 */

import { mkdtempSync, mkdirSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import {
  AUTH_ENV_VARS,
  NATIVE_CLI_FAILURE_MARKERS,
  agentMessageTexts,
  cliStarted,
  dumpOutput,
  errorResponses,
  startServer,
} from "./smoke-driver.mjs";

function parseArgs(argv) {
  const args = { launcher: null, real: false, model: "claude-haiku-5-5", timeoutSec: 120 };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--launcher") args.launcher = argv[++i];
    else if (a === "--real") args.real = true;
    else if (a === "--model") args.model = argv[++i];
    else if (a === "--timeout") args.timeoutSec = Number(argv[++i]);
    else if (a === "--help" || a === "-h") {
      console.log("usage: verify-package.mjs --launcher <path> [--real] [--model <id>] [--timeout <seconds>]");
      process.exit(0);
    } else {
      console.error(`verify-package: unknown argument ${a}`);
      process.exit(2);
    }
  }
  if (!args.launcher) {
    console.error("verify-package: --launcher <path> is required");
    process.exit(2);
  }
  if (!Number.isFinite(args.timeoutSec) || args.timeoutSec <= 0) {
    console.error("verify-package: --timeout must be a positive number of seconds");
    process.exit(2);
  }
  return args;
}

async function main() {
  const args = parseArgs(process.argv.slice(2));
  const launcher = resolve(args.launcher);
  const tmp = mkdtempSync(join(tmpdir(), "cas-verify-"));
  const dirs = {
    sessions: join(tmp, "sessions"),
    config: join(tmp, "claude-config"),
    home: join(tmp, "claude-home"),
    cwd: join(tmp, "cwd"),
  };
  for (const d of Object.values(dirs)) mkdirSync(d, { recursive: true });

  const env = { ...process.env, CLAUDE_APP_SERVER_SESSIONS_DIR: dirs.sessions };
  delete env.CLAUDE_CODE_EXECUTABLE;
  delete env.CLAUDE_APP_SERVER_SIDECAR;
  if (!args.real) {
    for (const k of AUTH_ENV_VARS) delete env[k];
    env.ANTHROPIC_API_KEY = "sk-ant-invalid-for-ci";
    env.CLAUDE_CONFIG_DIR = dirs.config;
    env.CLAUDE_HOME = dirs.home;
  }

  const isScript = /\.(mjs|cjs|js)$/.test(launcher);
  const command = isScript ? process.execPath : launcher;
  const cmdArgs = isScript ? [launcher] : [];

  console.log(`verify-package: mode=${args.real ? "real" : "dummy-key"} model=${args.model}`);
  console.log(`verify-package: launcher=${launcher}`);
  console.log(`verify-package: temp=${tmp}`);

  const server = startServer({
    command,
    args: cmdArgs,
    env,
    cwd: dirs.cwd,
    failMarkers: NATIVE_CLI_FAILURE_MARKERS,
  });

  const timeoutMs = args.timeoutSec * 1000;
  let failure = null;
  let turnCompleted = null;
  try {
    const init = await server.request("initialize", { clientInfo: { name: "verify-package", version: "0.0.0" } });
    if (init.error) throw new Error(`initialize failed: ${JSON.stringify(init.error)}`);
    server.notify("initialized");

    const started = await server.request("thread/start", { model: args.model, cwd: dirs.cwd });
    if (started.error) throw new Error(`thread/start failed: ${JSON.stringify(started.error)}`);
    const threadId = started.result?.thread?.id;
    if (!threadId) throw new Error(`thread/start returned no thread id: ${JSON.stringify(started)}`);

    const turn = await server.request("turn/start", {
      threadId,
      input: [{ type: "text", text: "Reply with the single word OK." }],
    });
    if (turn.error) throw new Error(`turn/start failed: ${JSON.stringify(turn.error)}`);
    const turnId = turn.result?.turn?.id;

    turnCompleted = await server.waitFor(
      (m) =>
        m.method === "turn/completed" &&
        m.params?.threadId === threadId &&
        (!turnId || m.params?.turn?.id === turnId),
      { timeoutMs, label: "turn/completed" },
    );

    const t = turnCompleted.params.turn;
    console.log(`verify-package: turn/completed status=${t.status}${t.error ? ` error=${JSON.stringify(t.error)}` : ""}`);
    const evidence = cliStarted(server.messages, turnCompleted);
    if (!evidence) throw new Error("turn completed but the Claude CLI never started (no thread/session/init, no agent message)");
    console.log(`verify-package: Claude CLI started: ${evidence}`);

    if (args.real) {
      const errs = errorResponses(server.messages);
      if (errs.length > 0) throw new Error(`JSON-RPC error response(s): ${JSON.stringify(errs)}`);
      if (t.status !== "completed") throw new Error(`turn finished with status ${t.status}`);
      const texts = agentMessageTexts(server.messages, turnCompleted);
      if (texts.length === 0) throw new Error("turn completed without an agent message");
      console.log(`verify-package: agent message: ${JSON.stringify(texts.join("\n"))}`);
    } else {
      console.log("verify-package: turn completed; an auth/API error here is expected with the dummy key");
    }
  } catch (e) {
    failure = e;
  }

  const exit = failure ? await server.kill() : await server.close();
  // A marker can arrive in the final flush, after turn/completed.
  const late = [...server.stdoutLines, ...server.stderrLines].find((l) =>
    NATIVE_CLI_FAILURE_MARKERS.some((m) => l.includes(m)),
  );
  if (!failure && late) failure = new Error(`found failure marker in output: ${late}`);

  dumpOutput(server);
  console.log(`verify-package: server exit code=${exit.code} signal=${exit.signal}`);
  rmSync(tmp, { recursive: true, force: true });

  if (failure) {
    console.error(`verify-package: FAIL: ${failure.message}`);
    process.exit(1);
  }
  console.log("verify-package: PASS");
}

main().catch((e) => {
  console.error(`verify-package: FAIL: ${e.stack ?? e.message}`);
  process.exit(1);
});
