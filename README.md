# claude-app-server

JSON-RPC server that exposes the official **Claude Agent SDK** to any client
over a wire protocol modeled on [`codex app-server`](https://github.com/openai/codex/tree/main/codex-rs/app-server).

```
┌─────────────────┐    JSON-RPC 2.0   ┌──────────────────────┐    @anthropic-ai/   ┌──────────────────┐
│ your client     │  (stdio JSONL)    │ claude-app-server    │  claude-agent-sdk   │  Anthropic API   │
│ (VS Code, web,  │ ◀───────────────▶ │ (Rust frontend +     │ ──────────────────▶ │  api.anthropic   │
│  desktop, CLI)  │                   │  TypeScript sidecar) │                     │  .com            │
└─────────────────┘                   └──────────────────────┘                     └──────────────────┘
```

Why two languages? Rust owns the protocol surface, transport, thread state
and multi-client fan-out. The TypeScript sidecar owns the agent loop
(tool use, MCP, hooks, skills, subagents, sessions) by hosting
`@anthropic-ai/claude-agent-sdk`, which is the official Claude SDK
implementation. The split keeps the protocol layer fast and statically
typed while letting the SDK update itself with Claude Code releases.

> **This is not** the official `claude` CLI or Claude Code product. It is a
> standalone server that lets you build your own client on top of the
> Claude agent. Authentication piggybacks on `claude login`.

## Install (users)

```bash
npx @renkoya1/claude-app-server          # one-off run
npm i -g @renkoya1/claude-app-server     # install globally
```

That's the whole install. `npm install` runs a `postinstall` step that
downloads the Rust binary for your platform from this package's GitHub
Release (if your package manager blocks install scripts, the launcher
downloads it on first start instead). Supported platforms:
`darwin-arm64`, `darwin-x64`, `linux-x64`, `linux-arm64`.

The package ships:
- `bin/launcher.mjs` — Node wrapper that exec's the Rust binary.
- `dist/sidecar/` — the compiled TypeScript sidecar (plain JS, no bundled
  `node_modules`).
- `@anthropic-ai/claude-agent-sdk` as a normal dependency, so npm installs
  the Claude Code CLI binary for *your* platform alongside it.
- `dist/bin/<platform>/claude-app-server` — Rust binary for your platform,
  downloaded by `postinstall`.

## Authentication

This server uses `@anthropic-ai/claude-agent-sdk`, which is the same
engine that powers the `claude` CLI / Claude Code app. **If you have
already run `claude login`, you do not need any environment variables.**

Credential resolution order (same as the official `claude` CLI):

1. `ANTHROPIC_API_KEY` env var, if set, takes precedence.
2. OAuth tokens written by `claude login`:
   - macOS: Keychain entry `Claude Code-credentials`.
   - Linux / Windows: `~/.claude/.credentials.json`.
3. AWS Bedrock / Google Vertex credentials, if configured for the SDK.

If a turn fails with `Native CLI binary for <platform> not found` (the
SDK's per-platform CLI package was not installed, e.g. because optional
dependencies were skipped with `--omit=optional`), point it at a `claude`
binary already on your machine instead of reinstalling:

```bash
CLAUDE_CODE_EXECUTABLE=$(which claude) npx @renkoya1/claude-app-server
```

So the two usual setups are:

```bash
# You already use Claude Code — nothing to do.
claude login                                  # one-time
npx @renkoya1/claude-app-server

# Or you want raw API key access (no Claude subscription):
ANTHROPIC_API_KEY=sk-ant-... npx @renkoya1/claude-app-server
```

## Building a custom agent

You have **two parallel ways** to configure an agent, and you can mix
them freely. Both produce a fully working Claude Agent SDK session
behind the JSON-RPC surface.

### Way 1 — Filesystem conventions (no code, file-based)

The Claude Agent SDK auto-loads everything from the standard Claude
Code directory layout. **Drop files in the right place and they just
work** — no JSON-RPC config required.

| Feature           | Location                                                                          | Notes                                          |
|-------------------|-----------------------------------------------------------------------------------|------------------------------------------------|
| Rules             | `~/.claude/CLAUDE.md` (user) and `<cwd>/CLAUDE.md` (project)                      | Injected into the system prompt.               |
| Skills            | `~/.claude/skills/<name>/SKILL.md`, `<cwd>/.claude/skills/<name>/SKILL.md`        | The model invokes them via the `Skill` tool.   |
| Subagents (file)  | `~/.claude/agents/<name>.md`, `<cwd>/.claude/agents/<name>.md`                    | Reachable from the `Task` tool.                |
| Slash commands    | `~/.claude/commands/<name>.md`, `<cwd>/.claude/commands/<name>.md`                | User invokes as `/<name>`.                     |
| Hooks             | `~/.claude/settings.json` `hooks` field                                            | PreToolUse / PostToolUse / etc.                |
| Memories          | `~/.claude/memories/*.md`                                                          | Loaded into context as agent recall.           |
| MCP servers       | `~/.claude/mcp.json`                                                               | Auto-connected.                                |
| Settings          | `~/.claude/settings.json`, `<cwd>/.claude/settings.json`, `.claude/settings.local.json` | All SDK settings keys.                    |

You can ship an agent as a self-contained bundle:

```
my-agent-bundle/
├── CLAUDE.md                              # rules
└── .claude/
    ├── settings.json                       # SDK settings
    ├── skills/
    │   └── sql-expert/SKILL.md
    ├── agents/
    │   └── sql-reviewer.md
    ├── commands/
    │   └── analyze-query.md                # /analyze-query
    └── mcp.json
```

Then tell the server to use it as the working directory:

```json
{ "method": "thread/start", "params": { "cwd": "/path/to/my-agent-bundle" } }
```

The SDK reads `CLAUDE.md`, the skills, the file subagents, the slash
commands, and the MCP servers automatically. **No protocol options
needed.**

### Way 2 — Programmatic config via JSON-RPC

`thread/start` and `turn/start` are **open-ended**: any field the
official `@anthropic-ai/claude-agent-sdk` `Options` type accepts is
forwarded verbatim into `query({ options })`. New SDK options work
without a protocol bump.

Common knobs:

| `params` key              | Effect                                                                  |
|---------------------------|-------------------------------------------------------------------------|
| `model`                   | Pick the model (`claude-opus-5-5`, `claude-sonnet-5-5`, `claude-haiku-5-5`, `claude-fable-5-2`, ...). Omitted → your Claude Code default (or `--model` / `ANTHROPIC_MODEL`). |
| `systemPrompt`            | Replace the default Claude Code system prompt with your own. Omitted → the Claude Code preset (`{ "type": "preset", "preset": "claude_code" }`), including Claude Code behaviours such as auto-memory. |
| `cwd`                     | Working directory the agent operates from.                              |
| `additionalDirectories`   | Extra directories the agent may read/write beyond `cwd`.                |
| `permissionMode`          | `default` / `acceptEdits` / `bypassPermissions` / `plan` / `dontAsk` / `auto`. Omitted → `bypassPermissions`, or `default` when `bridgeCanUseTool` is on (see *Bridged callbacks*). |
| `allowedTools`            | Restrict the agent to a tool whitelist (e.g. `["Read", "Grep"]`).       |
| `disallowedTools`         | Tool blacklist (e.g. `["Bash"]` to forbid shell exec).                  |
| `maxTurns`                | Cap the autonomous tool-use loop length.                                |
| `env`                     | Env vars passed into the agent's child processes.                       |
| `skills`                  | `"all"` or an array of skill names to enable.                           |
| `mcpServers`              | Per-thread MCP server registration (DB connectors, internal tools, ...).|
| `agents`                  | Programmatic subagents reachable via the `Task` tool.                   |
| `settingSources`          | Subset of `user` / `project` / `local` to read settings from.           |
| `bridgeCanUseTool`        | `true` → tool calls emit `item/*/requestApproval`; client replies with `permission/respond` (see *Bridged callbacks*). |
| `bridgeHooks`             | `"all"` or array of hook events → server emits `hook/started`/`hook/completed`. |

Example — a SQL-only agent with a DB-backed MCP server:

```json
{
  "method": "thread/start",
  "id": 1,
  "params": {
    "model": "claude-sonnet-5-5",
    "systemPrompt": "You are a SQL expert. Use the `db` MCP to query.",
    "permissionMode": "plan",
    "allowedTools": ["Read", "Grep"],
    "skills": ["sql-expert"],
    "maxTurns": 8,
    "mcpServers": {
      "db": {
        "type": "stdio",
        "command": "node",
        "args": ["mcp-postgres.js"],
        "env": { "DATABASE_URL": "postgres://localhost/app" }
      }
    },
    "agents": {
      "performance-reviewer": {
        "description": "Reviews SQL plans for performance issues.",
        "prompt": "You audit query plans. Use EXPLAIN ANALYZE.",
        "tools": ["Read"]
      }
    }
  }
}
```

### Way 3 — Hybrid (file defaults, JSON-RPC overrides)

Filesystem conventions provide the baseline; JSON-RPC params override
or extend per session. This is the most common production setup —
ship a `.claude/` skill/agent bundle with your UI, and let the user
flip `permissionMode`, `model`, `systemPrompt` from the UI.

```json
{
  "method": "thread/start",
  "params": {
    "cwd": "/path/to/my-agent-bundle",     // file conventions load here
    "systemPrompt": "User-selected persona", // override CLAUDE.md preset
    "permissionMode": "plan",                // UI choice
    "skills": ["sql-expert", "git-helper"]   // narrow file skills
  }
}
```

### Bridged callbacks (`canUseTool`, `hooks`)

JavaScript callbacks cannot cross a JSON boundary, but the sidecar
bridges them as request/response events:

```jsonc
// Opt-in once at thread/start:
{ "method": "thread/start", "params": { ..., "bridgeCanUseTool": true, "bridgeHooks": "all" } }

// Then server emits e.g.:
// {"method":"item/commandExecution/requestApproval","params":{"requestId":"...","sessionId":"thr_...","toolName":"Bash","toolUseId":"...","input":{...}}}
// Client must reply (allow runs the tool with its original input unless you pass `updatedInput`):
{ "method": "permission/respond", "id": 99, "params": { "requestId": "...", "decision": { "behavior": "allow" } } }
// or deny:
{ "method": "permission/respond", "id": 99, "params": { "requestId": "...", "decision": { "behavior": "deny", "message": "not allowed" } } }
```

Approval requests only fire when the SDK actually asks: with
`bridgeCanUseTool: true` and no explicit `permissionMode`, threads run in
`default` mode (the global default, `bypassPermissions`, skips every
check). The SDK waits until you reply, so a client that enables the bridge
must answer each request.

Same pattern for hooks: server emits `hook/started` / `hook/completed`
with the hook payload; client optionally replies via `hook/respond`.

### Runtime control (mid-session steering)

Once a session is running, mutate it without recreating:

| Method                            | Effect                                                  |
|-----------------------------------|---------------------------------------------------------|
| `thread/model/set`                | Switch model mid-session.                               |
| `thread/maxThinkingTokens/set`    | Adjust extended-thinking budget.                        |
| `agent/define`                    | Add a new programmatic subagent (recreates the session; the conversation is resumed). |
| `agent/list` / `agent/remove`     | Inspect / remove current subagents.                     |
| `mcpServer/set`                   | Reconfigure MCP servers.                                |
| `turn/steer`                      | Append user input to the active turn without new turn.  |
| `turn/interrupt`                  | Interrupt the active turn; it completes with status `interrupted`. |

### Conversations survive restarts

Each thread maps to one Claude Agent SDK session whose id is the UUID in
the thread id (`thr_<uuid>`). The SDK keeps the transcript, and every time
the server (re)opens a thread's session it resumes that transcript at the
thread's newest turn. So the model keeps its context across server
restarts, `thread/resume`, session recreates (`agent/define`, sidecar
restarts), and:

- `thread/fork` — the fork starts from the source conversation as it was
  when forked;
- `thread/rollback` — the model forgets the rolled-back turns too (with
  `enableFileCheckpointing: true`, files are rewound as well).

Thread options (permission mode, allowed tools, bridges, …) and settings
are stored with the thread and survive restarts and forks. Pass your own
`resume` / `sessionId` / `continue` in `thread/start` to manage SDK
sessions yourself. Threads created before 0.6 start a fresh SDK session
on their next turn.

### Feature parity with Claude Code

Everything the official Claude Code CLI supports works here, with one
exception:

| SDK feature                                    | Status                                                    |
|------------------------------------------------|-----------------------------------------------------------|
| File-based: rules, skills, subagents, commands, hooks, memories, MCP, settings | ✅ Auto-loaded by the SDK |
| Programmatic: `agents`, `mcpServers` (stdio/sse/http), `systemPrompt`, etc. | ✅ Pass via `thread/start params` |
| `canUseTool` callback                          | ✅ Via `bridgeCanUseTool: true`                            |
| `hooks` callbacks                              | ✅ Via `bridgeHooks: "all"`                                |
| Runtime control (model, permission mode, MCP) | ✅ Via `thread/*/set` endpoints                            |
| `createSdkMcpServer()` + `tool()` (in-process JS tool) | ⚠️ Fork the sidecar (see below)                       |

For in-process JS tools, ship a custom sidecar:

```bash
# your-custom-sidecar.mjs imports claude-agent-sdk + adds tools via tool()
CLAUDE_APP_SERVER_SIDECAR=/path/to/your-custom-sidecar.mjs \
  npx @renkoya1/claude-app-server
```

The `CLAUDE_APP_SERVER_SIDECAR` env var lets you swap the default
sidecar with your own — every other piece of the server (transport,
thread store, JSON-RPC dispatch) stays intact.

### Notes

- The frontend does **not** type-check unknown keys; the SDK rejects
  malformed shapes and the turn fails: the server emits an `error`
  notification and a `turn/completed` whose turn has `status: "failed"`
  and the SDK's message in `error`.
- The full SDK `Options` reference:
  https://github.com/anthropics/claude-agent-sdk-typescript

## Build from source (contributors)

You only need this section if you cloned the repo to develop the server
itself. End users should use `npx` above.

```bash
git clone https://github.com/RenKoya1/claude-app-server.git
cd claude-app-server
npm ci                         # root deps: Agent SDK + tsc/tsx (postinstall skips the download in a checkout)
npm run build                  # npm ci + tsc + cargo build --release + stage dist/
cargo test --workspace         # Rust unit + integration tests
npm run test:sidecar           # sidecar unit tests
node bin/launcher.mjs          # run it
```

## Run

`claude-app-server` speaks newline-delimited JSON-RPC 2.0 on stdin/stdout.
Drive it from your client:

```bash
{
  printf '%s\n' '{"id":1,"method":"initialize","params":{"clientInfo":{"name":"demo","version":"0.1.0"}}}'
  printf '%s\n' '{"method":"initialized","params":{}}'
  printf '%s\n' '{"id":2,"method":"thread/start","params":{"model":"claude-haiku-5-5"}}'
  # remember thr_xxx from id:2 result
  printf '%s\n' '{"id":3,"method":"turn/start","params":{"threadId":"thr_xxx","input":[{"type":"text","text":"hello"}]}}'
} | npx claude-app-server
```

You will see `item/agentMessage/delta` notifications stream the response,
followed by a final `turn/completed` with token usage.

### Environment variables (all optional)

| Var                            | Meaning                                                                 |
|--------------------------------|-------------------------------------------------------------------------|
| `ANTHROPIC_MODEL`              | default model when `thread/start` omits one.                            |
| `ANTHROPIC_API_KEY`            | raw API key. Only needed if you don't use `claude login` for auth.      |
| `CLAUDE_HOME`                  | reported as `codexHome` in `initialize` (default `~/.claude`).          |
| `CLAUDE_CODE_EXECUTABLE`       | path to the Claude Code CLI binary passed to the SDK as `pathToClaudeCodeExecutable`. Set this if the SDK's per-platform native binary is missing (e.g. optional dependencies were skipped with `--omit=optional`), for example `CLAUDE_CODE_EXECUTABLE=/opt/homebrew/bin/claude`. A `pathToClaudeCodeExecutable` set explicitly in `thread/start` session options takes precedence. |
| `CLAUDE_APP_SERVER_SIDECAR`    | override the sidecar script path. Auto-set by the launcher.             |
| `CLAUDE_APP_SERVER_SKIP_DOWNLOAD=1` | skip the postinstall binary download.                              |
| `CLAUDE_APP_SERVER_RELEASE_URL` | override the binary download template used by postinstall.            |
| `RUST_LOG`                     | tracing filter, e.g. `info,claude_app_server=debug`.                    |
| `LOG_FORMAT=json`              | emit JSON tracing lines on stderr.                                      |

## Protocol overview

The wire protocol mirrors `codex app-server` so a client already written
against Codex can talk to this server with minimal changes:

- Newline-delimited JSON. `jsonrpc` field omitted.
- Required `initialize` handshake per connection. Other requests before
  `initialize` are rejected with code `-32600 Not initialized` (same as
  codex).
- Repeated `initialize` calls return `-32003 Already initialized`.
- When the ingress queue saturates, requests are rejected with code
  `-32001 Server overloaded; retry later.` — retry with backoff.

### Supported methods

#### Lifecycle

| Method        | Notes                                                          |
|---------------|----------------------------------------------------------------|
| `initialize`  | Handshake; must precede every other request on a connection.   |
| `initialized` | Notification acking the handshake.                             |

#### Threads

| Method                 | Notes                                                                  |
|------------------------|------------------------------------------------------------------------|
| `thread/start`         | Create a thread. Accepts `model`, `cwd`, `ephemeral`, `systemPrompt`.  |
| `thread/resume`        | Reopen a thread by id; supports `excludeTurns`.                        |
| `thread/fork`          | Branch a thread; `ephemeral` supported.                                |
| `thread/list`          | In-memory list, sorted newest first.                                   |
| `thread/loaded/list`   | Ids of currently loaded threads.                                       |
| `thread/read`          | Returns the stored thread; `includeTurns` hydrates history.            |
| `thread/archive`       | Move thread out of the active set; emits `thread/archived`.            |
| `thread/unarchive`     | Restore an archived thread; emits `thread/unarchived`.                 |
| `thread/unsubscribe`   | Stop receiving events for a thread; emits `thread/closed`.             |
| `thread/name/set`      | Rename a thread; emits `thread/name/updated`.                          |
| `thread/inject_items`  | Push raw SDK user messages into a session's input stream.              |
| `thread/compact/start` | Request manual context compaction.                                     |
| `thread/goal/set`      | Create/update the persisted goal; emits `thread/goal/updated`.         |
| `thread/goal/get`      | Read the current goal (`null` if none).                                |
| `thread/goal/clear`    | Remove the goal; emits `thread/goal/cleared` if state changed.         |

#### Turns

| Method           | Notes                                                                   |
|------------------|-------------------------------------------------------------------------|
| `turn/start`     | Stream a turn through the Claude Agent SDK. Tools/MCP/skills/hooks work.|
| `turn/interrupt` | Interrupt the in-flight turn; it completes with status `interrupted`.   |
| `turn/steer`     | Append additional user input to the active turn.                        |

#### Models / config

| Method        | Notes                                                                |
|---------------|----------------------------------------------------------------------|
| `model/list`  | Reports Opus 4.7, Sonnet 4.6, Haiku 4.5.                             |
| `config/read` | Effective model, claude home, platform, current cwd.                 |

#### Skills / hooks / MCP

| Method                     | Notes                                                       |
|----------------------------|-------------------------------------------------------------|
| `skills/list`              | Discover `SKILL.md` files under `~/.claude/skills/`.        |
| `hooks/list`               | Placeholder until the SDK exposes a hook discovery API.     |
| `mcpServerStatus/list`     | Placeholder until the SDK exposes MCP status API.           |
| `mcpServer/tool/call`      | Currently returns `-32601`; route through `turn/start`.     |

#### Filesystem

| Method                | Notes                                                                |
|-----------------------|----------------------------------------------------------------------|
| `fs/readFile`         | Return base64-encoded bytes for an absolute file path.               |
| `fs/writeFile`        | Write base64-decoded bytes to an absolute path; parents auto-created.|
| `fs/createDirectory`  | `recursive` defaults to `true`.                                      |
| `fs/getMetadata`      | `isDirectory` / `isFile` / `isSymlink` / `createdAtMs` / `modifiedAtMs` / `sizeBytes`. |
| `fs/readDirectory`    | Sorted child entries with `isDirectory` / `isFile`.                  |
| `fs/remove`           | `recursive` / `force` default to `true`.                             |
| `fs/copy`             | Files copy directly; directories require `recursive: true`.          |
| `fs/watch`            | Cross-platform notify-backed watcher with `watchId`-keyed routing.   |
| `fs/unwatch`          | Cancel a registered watcher.                                         |

#### Command exec

| Method                    | Notes                                                                   |
|---------------------------|-------------------------------------------------------------------------|
| `command/exec`            | Spawn argv, capture stdout/stderr/exit. Optional streaming via `processId` + `streamStdoutStderr`. |
| `command/exec/write`      | Write base64 stdin to a running streaming process (or close stdin).     |
| `command/exec/terminate`  | Kill a running streaming process.                                       |

> `command/exec` is **unsandboxed**. Codex enforces a sandbox; we leave that to the host environment. Use only with trusted local UIs.

### Notifications emitted

- `thread/started`, `thread/archived`, `thread/unarchived`,
  `thread/name/updated`, `thread/goal/updated`, `thread/goal/cleared`,
  `thread/closed`.
- `thread/status/changed` on idle/active transitions.
- `turn/started`, `turn/completed` (with `tokenUsage`). The turn's
  `status` is `completed`, `failed` (with `error`) or `interrupted`.
- `error` (codex shape: `{ error: { message }, willRetry: false, threadId,
  turnId }`) when a turn fails — e.g. the CLI could not start, the session
  died, or the API returned an error.
- `item/started`, `item/completed`, `item/agentMessage/delta`.
- `fs/changed` (per `watchId`).
- `command/exec/outputDelta` (when `streamStdoutStderr: true`).

### Item kinds streamed

- `userMessage` — recorded on `turn/start`.
- `agentMessage` — the assistant's text reply.
- `toolUse` — the assistant invoked a tool (`Bash`, `Read`, `Edit`, MCP tool, …).
- `toolResult` — the result of a tool invocation; `isError` flags failures.
- `reasoning` — extended thinking output, when enabled.

## Gaps vs Codex app-server

These exist in `codex-rs/app-server` but are not implemented (a client
calling a missing method gets `-32601 Method not supported`), or are
implemented with a different shape:

| Area                        | Status                                                          |
|-----------------------------|-----------------------------------------------------------------|
| Approvals                   | Sent as notifications answered with `permission/respond`, not as server→client JSON-RPC requests; no `serverRequest/resolved`. |
| Item types                  | `toolUse` / `toolResult` instead of `commandExecution` / `fileChange` / `mcpToolCall`; `reasoning` is `{ text }`. |
| Account / auth              | `account/read` only; no `account/login/*`, `account/logout`, `account/rateLimits/*`. Run `claude login`. |
| `config/read`, `model/list` | Simpler shapes than codex (`config/read` is flat; model entries lack reasoning-effort fields). |
| `process/spawn` / PTY exec  | Use `command/exec`. No PTY mode, no resize, no sandbox.         |
| `thread/revert`, `thread/delete`, `thread/search` | Not implemented (`thread/rollback` is).         |
| `marketplace/*`, `plugin/*`, `thread/realtime/*`, `windowsSandbox/*`, `feedback/upload` | Not implemented. |
| `mcpServer/tool/call`       | Not supported by the SDK; MCP tools run through turns.          |

## Repository layout

```
claude/
├── package.json           # npm package manifest (also the sidecar's deps)
├── bin/launcher.mjs       # `claude-app-server` entry point
├── scripts/
│   ├── build-local.sh     # npm ci + tsc + cargo + stage dist/
│   ├── postinstall.mjs    # download the platform binary (shipped)
│   ├── release.mjs        # maintainer release flow
│   ├── check-pack.mjs     # package contents / size check
│   └── verify-package.mjs # real-turn check of an installed package
├── dist/
│   ├── sidecar/           # compiled TS sidecar (shipped)
│   └── bin/<triple>/      # Rust binary (downloaded, not in the tarball)
├── crates/                # Rust source (not shipped; use cargo)
│   ├── claude-app-server/
│   ├── claude-app-server-protocol/
│   └── claude-app-server-transport/
├── sidecar/               # TS source (not shipped)
│   ├── tsconfig.json
│   └── src/
└── README.md
```

## Building a custom client

The simplest client is just JSON-RPC over a process pipe:

```ts
import { spawn } from "node:child_process";
import { createInterface } from "node:readline";

const server = spawn("npx", ["claude-app-server"], {
  stdio: ["pipe", "pipe", "inherit"],
});

let nextId = 1;
const pending = new Map<number, (result: any) => void>();
function request(method: string, params?: unknown): Promise<any> {
  const id = nextId++;
  server.stdin.write(JSON.stringify({ id, method, params }) + "\n");
  return new Promise((resolve) => pending.set(id, resolve));
}

createInterface({ input: server.stdout }).on("line", (line) => {
  const msg = JSON.parse(line);
  if (msg.id !== undefined && pending.has(msg.id)) {
    pending.get(msg.id)!(msg.result ?? msg.error);
    pending.delete(msg.id);
  } else if (msg.method === "item/agentMessage/delta") {
    process.stdout.write(msg.params.delta);
  } else if (msg.method === "turn/completed") {
    console.log("\n[done]", msg.params.turn.status, msg.params.tokenUsage);
  }
});

await request("initialize", { clientInfo: { name: "demo", version: "0.0.1" } });
server.stdin.write(JSON.stringify({ method: "initialized", params: {} }) + "\n");
const { thread } = await request("thread/start", {});
await request("turn/start", { threadId: thread.id, input: [{ type: "text", text: "hello" }] });
```

(Real clients should also handle error responses, `error` notifications
and failed / interrupted turns.)

## Caveats

- The Rust → TypeScript IPC is internal and may change between versions.
  Speak to the JSON-RPC surface, not the sidecar.
- `claude login` itself is not implemented here. Run the official `claude`
  CLI once to populate credentials.
- The Rust binary is downloaded from GitHub Releases on `npm install`, or
  on first start if install scripts were blocked (pnpm ≥ 10, npm
  `allowScripts`, `--ignore-scripts`). To fetch it ahead of time, run
  `node <package root>/scripts/postinstall.mjs`. `HTTPS_PROXY` is honoured
  on Node 22.21+ / 24.5+. Sandboxed environments without outbound HTTP
  need `CLAUDE_APP_SERVER_RELEASE_URL` pointing at a mirror, or
  `npm run build` from a source checkout.
- An install takes about 470 MB on disk, mostly the Claude Code CLI that
  the Agent SDK installs for your platform.

## Contributing

We welcome PRs. Please read [`CONTRIBUTING.md`](CONTRIBUTING.md) before
opening one.

**Releases are restricted to maintainers.** Only repository maintainers
with push access to `RenKoya1/claude-app-server` (and the `NPM_TOKEN`
secret on this GitHub repo) can publish to npm. Contributors should:

- Fork the repo on GitHub.
- Push a feature branch to your fork.
- Open a PR against `RenKoya1/claude-app-server:main`.

A maintainer will review, merge, and cut the next release (see
[`RELEASING.md`](RELEASING.md) for the procedure they follow).
