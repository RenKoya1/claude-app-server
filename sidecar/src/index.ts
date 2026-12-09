/**
 * Claude app-server sidecar.
 *
 * Long-lived Node process spawned by the Rust frontend. Communicates over
 * stdin/stdout using newline-delimited JSON. The Rust side issues commands
 * (createSession, turn, interrupt, closeSession, query-control commands).
 * This process drives `@anthropic-ai/claude-agent-sdk` and streams agent
 * activity back as events.
 *
 * Design rules:
 *  - SessionOptions is an opaque JSON blob. Every key the SDK Options type
 *    accepts works without sidecar code changes. Bridge flags
 *    (`bridgeCanUseTool`, `bridgeHooks`) opt-in to event-based callbacks.
 *  - One persistent Query handle per session. Control commands
 *    (setModel, setPermissionMode, interrupt, rewindFiles, ...) operate
 *    on the live handle instead of recreating the loop.
 *  - canUseTool + hooks are bridged through `permissionRequest` /
 *    `hookStarted` / `hookCompleted` events plus a `permissionResponse`
 *    inbound command to fulfill blocking promises.
 */

import {
  query,
  getSessionInfo,
  HOOK_EVENTS,
  type Options,
  type Query,
  type SDKMessageOrigin,
  type SDKUserMessage,
  type HookEvent as SdkHookEvent,
  type HookInput,
  type HookJSONOutput,
  type HookCallbackMatcher,
  type CanUseTool,
  type PermissionUpdate,
  type PermissionResult,
  type McpServerConfig,
} from "@anthropic-ai/claude-agent-sdk";
import * as readline from "node:readline";
import { randomUUID } from "node:crypto";
import { existsSync, readdirSync, readFileSync } from "node:fs";
import { extname, join } from "node:path";
import {
  resolvePathToClaudeCodeExecutable,
  resolveSessionIdentity,
  resolveSystemPrompt,
  type SessionIdentityInputs,
} from "./options.js";

// --- Permissive option blob ---------------------------------------------

type SessionOptionsRaw = Record<string, unknown> & {
  /**
   * Bridge canUseTool through the IPC: every tool invocation emits a
   * `permissionRequest` event with a fresh `requestId`. The sidecar then
   * blocks the SDK callback until the Rust side replies with a
   * `permissionResponse` command carrying the same `requestId`.
   */
  bridgeCanUseTool?: boolean;
  /**
   * Bridge hooks for the listed events. For each event a callback is
   * registered that emits `hookStarted` and `hookCompleted` events with
   * the hook payload. The callback returns `{ continue: true }` after
   * emitting (fire-and-forget). Use the optional `bridgeHookResponses`
   * flag (per event) to also block on `hookResponse` IPC commands.
   */
  bridgeHooks?: SdkHookEvent[] | "all";
  /**
   * When `bridgeHooks` is set, optionally request the Rust side to reply
   * with `hookResponse` so the bridge can return a non-default
   * HookJSONOutput. Default false (fire-and-forget).
   */
  bridgeHookResponses?: boolean;
  /**
   * SDK session UUID this thread maps to (the Rust side derives it from
   * the thread id). The sidecar resumes the SDK session when its
   * transcript exists, otherwise starts a new one with this id, so the
   * model keeps its context across server restarts and session recreates.
   */
  bridgeSessionUuid?: string;
  /** For forked threads: SDK session UUID to fork from on first start. */
  bridgeForkFromUuid?: string;
  /**
   * Resume the transcript only up to this SDK message UUID: the last
   * message of the thread's newest turn. Pins the branch after a rollback
   * and the snapshot point of a fork.
   */
  bridgeResumeAtUuid?: string;
};

// --- IPC frames ---------------------------------------------------------

type TurnInput =
  | { type: "text"; text: string }
  | { type: "image"; url: string }
  | { type: "localImage"; path: string };

type InboundCommand =
  | { id: string; type: "createSession"; sessionId: string; options?: SessionOptionsRaw }
  | { id: string; type: "turn"; sessionId: string; turnId: string; input: TurnInput[] }
  | { id: string; type: "steerTurn"; sessionId: string; turnId: string; input: TurnInput[] }
  | { id: string; type: "injectItems"; sessionId: string; items: unknown[] }
  | { id: string; type: "interrupt"; sessionId: string; turnId: string }
  | { id: string; type: "compact"; sessionId: string }
  | { id: string; type: "closeSession"; sessionId: string }
  // --- query control ---
  | { id: string; type: "setModel"; sessionId: string; model?: string }
  | {
      id: string;
      type: "setPermissionMode";
      sessionId: string;
      // SDK 0.3 PermissionMode. We pass the string straight through so
      // future modes work without an interface bump.
      mode: "default" | "acceptEdits" | "bypassPermissions" | "plan" | "dontAsk" | "auto" | string;
    }
  | {
      id: string;
      type: "setMaxThinkingTokens";
      sessionId: string;
      maxThinkingTokens: number | null;
    }
  | {
      id: string;
      type: "setMcpServers";
      sessionId: string;
      servers: Record<string, unknown>;
    }
  | { id: string; type: "rewindFiles"; sessionId: string; userMessageId: string; dryRun?: boolean }
  | { id: string; type: "supportedCommands"; sessionId: string }
  | { id: string; type: "supportedModels"; sessionId: string }
  | { id: string; type: "mcpServerStatus"; sessionId: string }
  | { id: string; type: "accountInfo"; sessionId: string }
  // --- bridge responses ---
  | {
      id: string;
      type: "permissionResponse";
      requestId: string;
      result: BridgePermissionResponse;
    }
  | {
      id: string;
      type: "hookResponse";
      requestId: string;
      output: HookJSONOutput;
    }
  // --- legacy lists kept for clients that already use them ---
  | { id: string; type: "listSkills"; cwds?: string[] }
  | { id: string; type: "listHooks"; cwds?: string[] }
  | { id: string; type: "listMcpServers"; sessionId?: string }
  | {
      id: string;
      type: "callMcpTool";
      sessionId?: string;
      server: string;
      tool: string;
      arguments?: Record<string, unknown>;
    }
  | { id: string; type: "shutdown" };

type BridgePermissionResponse =
  | {
      behavior: "allow";
      updatedInput?: Record<string, unknown>;
      updatedPermissions?: PermissionUpdate[];
    }
  | { behavior: "deny"; message: string; interrupt?: boolean };

type OutboundEvent =
  | { type: "ack"; id: string; ok: true }
  | { type: "ack"; id: string; ok: false; error: string }
  | { type: "result"; id: string; ok: true; payload: unknown }
  | { type: "ready" }
  | { type: "log"; level: "info" | "warn" | "error"; msg: string }
  | { type: "sessionReady"; sessionId: string }
  | {
      type: "sessionInit";
      sessionId: string;
      sdkSessionId: string;
      model?: string;
      tools?: string[];
      mcpServers?: { name: string; status: string }[];
      slashCommands?: string[];
      skills?: string[];
      agents?: string[];
      permissionMode?: string;
      cwd?: string;
      claudeCodeVersion?: string;
    }
  | { type: "sessionClosed"; sessionId: string; reason?: string; superseded?: boolean }
  | { type: "turnStarted"; sessionId: string; turnId: string }
  | { type: "assistantDelta"; sessionId: string; turnId: string; itemId: string; delta: string }
  | { type: "assistantMessage"; sessionId: string; turnId: string; itemId: string; text: string }
  | {
      type: "toolUse";
      sessionId: string;
      turnId: string;
      toolUseId: string;
      name: string;
      input: unknown;
    }
  | {
      type: "toolResult";
      sessionId: string;
      turnId: string;
      toolUseId: string;
      content: unknown;
      isError: boolean;
    }
  | { type: "reasoning"; sessionId: string; turnId: string; itemId: string; text: string }
  | {
      type: "reasoningDelta";
      sessionId: string;
      turnId: string;
      itemId: string;
      delta: string;
    }
  | {
      type: "tokenUsageUpdated";
      sessionId: string;
      turnId: string;
      usage: unknown;
      modelUsage?: unknown;
    }
  | {
      type: "compactBoundary";
      sessionId: string;
      trigger: "manual" | "auto";
      preTokens: number;
    }
  | {
      type: "modelRerouted";
      sessionId: string;
      reason: string;
    }
  | {
      type: "turnCompleted";
      sessionId: string;
      turnId: string;
      isError: boolean;
      result?: string;
      errors?: string[];
      usage?: unknown;
      modelUsage?: unknown;
      totalCostUsd?: number;
      durationMs?: number;
      numTurns?: number;
      permissionDenials?: unknown[];
      structuredOutput?: unknown;
      subtype?: string;
      interrupted?: boolean;
      userMessageUuid?: string;
      lastMessageUuid?: string;
    }
  // Hook bridge ---------------------------------------------------------
  | {
      type: "hookEvent";
      sessionId: string;
      requestId: string;
      event: string;
      toolUseId?: string;
      payload: unknown;
      expectResponse: boolean;
    }
  // canUseTool bridge --------------------------------------------------
  | {
      type: "permissionRequest";
      sessionId: string;
      requestId: string;
      toolName: string;
      toolUseId: string;
      input: unknown;
      suggestions?: PermissionUpdate[];
      blockedPath?: string;
      decisionReason?: string;
      agentId?: string;
    };

// --- Output helpers -----------------------------------------------------

function emit(event: OutboundEvent): void {
  process.stdout.write(JSON.stringify(event) + "\n");
}

function log(level: "info" | "warn" | "error", msg: string): void {
  emit({ type: "log", level, msg });
}

// --- Session state ------------------------------------------------------

class SessionInputBuffer implements AsyncIterable<SDKUserMessage> {
  private queue: SDKUserMessage[] = [];
  private resolvers: ((value: IteratorResult<SDKUserMessage>) => void)[] = [];
  private closed = false;

  push(message: SDKUserMessage): void {
    if (this.closed) return;
    const resolver = this.resolvers.shift();
    if (resolver) {
      resolver({ value: message, done: false });
    } else {
      this.queue.push(message);
    }
  }

  close(): void {
    this.closed = true;
    while (this.resolvers.length > 0) {
      const resolver = this.resolvers.shift()!;
      resolver({ value: undefined as unknown as SDKUserMessage, done: true });
    }
  }

  [Symbol.asyncIterator](): AsyncIterator<SDKUserMessage> {
    return {
      next: () => {
        const queued = this.queue.shift();
        if (queued) {
          return Promise.resolve({ value: queued, done: false });
        }
        if (this.closed) {
          return Promise.resolve({ value: undefined as unknown as SDKUserMessage, done: true });
        }
        return new Promise<IteratorResult<SDKUserMessage>>((resolve) => {
          this.resolvers.push(resolve);
        });
      },
      return: () => {
        this.close();
        return Promise.resolve({ value: undefined as unknown as SDKUserMessage, done: true });
      },
    };
  }
}

interface PendingPermission {
  resolve: (result: PermissionResult) => void;
  reject: (err: Error) => void;
  toolUseID: string;
  input: Record<string, unknown>;
}

interface PendingHook {
  resolve: (out: HookJSONOutput) => void;
  reject: (err: Error) => void;
}

interface Session {
  sessionId: string;
  input: SessionInputBuffer;
  abort: AbortController;
  activeTurnId: string | null;
  options: SessionOptionsRaw;
  loopPromise: Promise<void>;
  sdkSessionId: string | null;
  query: Query | null;
  cumulativeUsage: Record<string, number>;
  pendingPermissions: Map<string, PendingPermission>;
  pendingHooks: Map<string, PendingHook>;
  /** Set by `interrupt`; the next `result` is reported as interrupted. */
  interruptRequested: boolean;
  /** UUID we stamped on the active turn's user message. */
  activeUserMessageUuid: string | null;
  /** UUID of the last assistant message seen in the active turn. */
  lastAssistantUuid: string | null;
  /** Error carried on the last assistant message (rate_limit, auth, ...). */
  lastAssistantError: string | null;
}

const sessions = new Map<string, Session>();

/**
 * Why recently-ended sessions ended. Lets `turn` on a dead session report
 * the root cause ("Native CLI binary ... not found") instead of a bare
 * "no such session". Bounded so it cannot grow without limit.
 */
const closedReasons = new Map<string, string>();
function rememberClosedReason(sessionId: string, reason: string): void {
  closedReasons.delete(sessionId);
  closedReasons.set(sessionId, reason);
  while (closedReasons.size > 256) {
    const oldest = closedReasons.keys().next().value;
    if (oldest === undefined) break;
    closedReasons.delete(oldest);
  }
}
function noSuchSession(sessionId: string): string {
  const why = closedReasons.get(sessionId);
  return why ? `no such session (session ended: ${why})` : "no such session";
}

function newReqId(prefix: string): string {
  return `${prefix}_${Math.random().toString(36).slice(2, 10)}${Date.now().toString(36)}`;
}

// --- Options builder ---------------------------------------------------

const BRIDGE_KEYS = new Set([
  "bridgeCanUseTool",
  "bridgeHooks",
  "bridgeHookResponses",
  "bridgeSessionUuid",
  "bridgeForkFromUuid",
  "bridgeResumeAtUuid",
]);
const HOOK_EVENT_NAMES: readonly SdkHookEvent[] = HOOK_EVENTS;

function buildOptions(session: Session, identity: Record<string, unknown>): Options {
  const raw = session.options ?? {};
  const opts: Record<string, unknown> = {};

  // Pass through any non-bridge key the SDK Options type accepts. We do
  // not enumerate the keys here on purpose — the SDK validates them and
  // any future field works without sidecar changes.
  for (const [k, v] of Object.entries(raw)) {
    if (BRIDGE_KEYS.has(k)) continue;
    if (v === undefined) continue;
    opts[k] = v;
  }

  const resolvedExecutable = resolvePathToClaudeCodeExecutable(
    opts.pathToClaudeCodeExecutable,
    process.env,
  );
  if (resolvedExecutable !== undefined) {
    opts.pathToClaudeCodeExecutable = resolvedExecutable;
  }

  // Always inject the abort controller from the session.
  opts.abortController = session.abort;

  // Default to partial-message streaming so the Rust frontend can
  // forward assistantDelta + reasoningDelta without extra plumbing.
  if (opts.includePartialMessages === undefined) {
    opts.includePartialMessages = true;
  }

  // Safety: bypassPermissions requires the SDK's explicit opt-in.
  if (opts.permissionMode === "bypassPermissions" && opts.allowDangerouslySkipPermissions === undefined) {
    opts.allowDangerouslySkipPermissions = true;
  }

  // The SDK treats an omitted systemPrompt as "" (no system prompt at
  // all). An app server for coding agents wants Claude Code's own prompt,
  // so omitted / null both mean the claude_code preset.
  opts.systemPrompt = resolveSystemPrompt(opts.systemPrompt);

  // Session identity (resume / fork / fresh with a fixed id).
  Object.assign(opts, identity);

  // mcpServers: clients pass plain JSON objects. The SDK accepts those
  // directly as McpServerConfig (process-transport variants). Anything
  // requiring an in-process McpServer instance must be configured via a
  // future `bridgeMcpServers` flag — not in scope here.
  // (No-op: opts.mcpServers already passed through.)

  // Hooks bridge ------------------------------------------------------
  const hookSel = raw.bridgeHooks;
  const wantHookResp = Boolean(raw.bridgeHookResponses);
  if (hookSel) {
    const events: readonly SdkHookEvent[] = hookSel === "all" ? HOOK_EVENT_NAMES : (Array.isArray(hookSel) ? hookSel : []);
    const hooks: Partial<Record<SdkHookEvent, HookCallbackMatcher[]>> = {};
    for (const event of events) {
      hooks[event] = [
        {
          hooks: [makeHookCallback(session, event, wantHookResp)],
        } satisfies HookCallbackMatcher,
      ];
    }
    opts.hooks = hooks;
  }

  // canUseTool bridge -------------------------------------------------
  if (raw.bridgeCanUseTool) {
    opts.canUseTool = makeCanUseTool(session);
  }

  return opts as Options;
}

function makeHookCallback(
  session: Session,
  event: SdkHookEvent,
  wantResponse: boolean,
) {
  return async (input: HookInput, toolUseId: string | undefined): Promise<HookJSONOutput> => {
    const requestId = newReqId("hook");
    if (wantResponse) {
      return await new Promise<HookJSONOutput>((resolve, reject) => {
        session.pendingHooks.set(requestId, { resolve, reject });
        emit({
          type: "hookEvent",
          sessionId: session.sessionId,
          requestId,
          event,
          toolUseId,
          payload: input,
          expectResponse: true,
        });
      });
    }
    emit({
      type: "hookEvent",
      sessionId: session.sessionId,
      requestId,
      event,
      toolUseId,
      payload: input,
      expectResponse: false,
    });
    return { continue: true };
  };
}

const HUMAN: SDKMessageOrigin = { kind: "human" };

function makeCanUseTool(session: Session): CanUseTool {
  return async (toolName, input, options) => {
    const requestId = newReqId("perm");
    return await new Promise<PermissionResult>((resolve, reject) => {
      session.pendingPermissions.set(requestId, {
        resolve,
        reject,
        toolUseID: options.toolUseID,
        input,
      });
      emit({
        type: "permissionRequest",
        sessionId: session.sessionId,
        requestId,
        toolName,
        toolUseId: options.toolUseID,
        input,
        suggestions: options.suggestions,
        blockedPath: options.blockedPath,
        decisionReason: options.decisionReason,
        agentId: options.agentID,
      });
      // Hook the abort signal so a session shutdown unblocks the SDK.
      options.signal.addEventListener("abort", () => {
        if (session.pendingPermissions.delete(requestId)) {
          reject(new Error("aborted"));
        }
      }, { once: true });
    });
  };
}

function inputToBlocks(input: TurnInput[]): SDKUserMessage["message"]["content"] {
  return input.map((chunk): { type: "text"; text: string } | { type: "image"; source: { type: "url"; url: string } | { type: "base64"; media_type: string; data: string } } => {
    switch (chunk.type) {
      case "text":
        return { type: "text", text: chunk.text };
      case "image":
        return { type: "image", source: { type: "url", url: chunk.url } };
      case "localImage": {
        const bytes = readFileSync(chunk.path);
        const ext = extname(chunk.path).slice(1).toLowerCase();
        const mediaType =
          ext === "jpg" || ext === "jpeg" ? "image/jpeg"
          : ext === "png" ? "image/png"
          : ext === "gif" ? "image/gif"
          : ext === "webp" ? "image/webp"
          : "application/octet-stream";
        return {
          type: "image",
          source: { type: "base64", media_type: mediaType, data: bytes.toString("base64") },
        };
      }
    }
  }) as unknown as SDKUserMessage["message"]["content"];
}

async function sessionTranscriptExists(sessionUuid: string, cwd: unknown): Promise<boolean> {
  try {
    const dir = typeof cwd === "string" && cwd ? cwd : process.cwd();
    return (await getSessionInfo(sessionUuid, { dir })) !== undefined;
  } catch (e) {
    log("warn", `getSessionInfo(${sessionUuid}) failed: ${e instanceof Error ? e.message : String(e)}`);
    return false;
  }
}

async function runSessionLoop(session: Session): Promise<void> {
  // Yield first: createSession must register the session and ack before
  // anything here can throw, or a synchronous failure would delete a
  // session that was never registered and leave a zombie behind.
  await null;
  let assistantItemId: string | null = null;
  let reasoningItemId: string | null = null;
  let crashReason: string | null = null;
  try {
    const raw = session.options ?? {};
    const identity = await resolveSessionIdentity({
      raw,
      sessionUuid: raw.bridgeSessionUuid,
      forkFromUuid: raw.bridgeForkFromUuid,
      resumeAtUuid: raw.bridgeResumeAtUuid,
      exists: (id) => sessionTranscriptExists(id, raw.cwd),
    } satisfies SessionIdentityInputs);
    const options = buildOptions(session, identity);
    const stream = query({ prompt: session.input, options });
    session.query = stream;
    for await (const message of stream) {
      switch (message.type) {
        case "system": {
          if ("subtype" in message && message.subtype === "init") {
            session.sdkSessionId = message.session_id ?? null;
            emit({
              type: "sessionInit",
              sessionId: session.sessionId,
              sdkSessionId: message.session_id,
              model: message.model,
              tools: message.tools,
              mcpServers: message.mcp_servers,
              slashCommands: message.slash_commands,
              skills: message.skills,
              agents: message.agents,
              permissionMode: message.permissionMode,
              cwd: message.cwd,
              claudeCodeVersion: message.claude_code_version,
            });
          } else if ("subtype" in message && message.subtype === "compact_boundary") {
            const m = message as unknown as {
              compact_metadata?: { trigger?: "manual" | "auto"; pre_tokens?: number };
            };
            emit({
              type: "compactBoundary",
              sessionId: session.sessionId,
              trigger: m.compact_metadata?.trigger ?? "manual",
              preTokens: m.compact_metadata?.pre_tokens ?? 0,
            });
          }
          break;
        }
        case "stream_event": {
          const ev = message.event as unknown as {
            type?: string;
            delta?: { type?: string; text?: string; thinking?: string };
            content_block?: { type?: string };
            index?: number;
          };
          if (ev?.type === "content_block_start") {
            if (ev.content_block?.type === "text") {
              assistantItemId = `msg_${cryptoRandom()}`;
            } else if (ev.content_block?.type === "thinking") {
              reasoningItemId = `rsn_${cryptoRandom()}`;
            }
          }
          if (ev?.type === "content_block_delta") {
            if (ev.delta?.type === "text_delta" && ev.delta.text) {
              if (!assistantItemId) assistantItemId = `msg_${cryptoRandom()}`;
              emit({
                type: "assistantDelta",
                sessionId: session.sessionId,
                turnId: session.activeTurnId ?? "",
                itemId: assistantItemId,
                delta: ev.delta.text,
              });
            } else if (ev.delta?.type === "thinking_delta" && ev.delta.thinking) {
              if (!reasoningItemId) reasoningItemId = `rsn_${cryptoRandom()}`;
              emit({
                type: "reasoningDelta",
                sessionId: session.sessionId,
                turnId: session.activeTurnId ?? "",
                itemId: reasoningItemId,
                delta: ev.delta.thinking,
              });
            }
          }
          if (ev?.type === "content_block_stop") {
            // Boundary — let the final assistant/result message carry the full text.
          }
          break;
        }
        case "assistant": {
          const am = message as unknown as {
            uuid?: string;
            parent_tool_use_id?: string | null;
            message?: { content?: Array<{ type: string; text?: string; id?: string; name?: string; input?: unknown; thinking?: string }>; usage?: unknown };
            error?: string;
          };
          // Only main-thread messages are valid rollback points; subagent
          // (sidechain) messages carry a parent_tool_use_id.
          if (am.uuid && !am.parent_tool_use_id) session.lastAssistantUuid = am.uuid;
          // `error` is an API-level failure class (rate_limit,
          // authentication_failed, billing_error, ...). Surface it on the
          // turn's completion instead of mislabelling it a model reroute.
          if (am.error) session.lastAssistantError = am.error;
          const blocks = am.message?.content ?? [];
          for (const block of blocks) {
            if (block.type === "text" && block.text) {
              emit({
                type: "assistantMessage",
                sessionId: session.sessionId,
                turnId: session.activeTurnId ?? "",
                itemId: assistantItemId ?? `msg_${cryptoRandom()}`,
                text: block.text,
              });
              assistantItemId = null;
            } else if (block.type === "tool_use") {
              emit({
                type: "toolUse",
                sessionId: session.sessionId,
                turnId: session.activeTurnId ?? "",
                toolUseId: block.id ?? `tu_${cryptoRandom()}`,
                name: block.name ?? "unknown",
                input: block.input,
              });
            } else if (block.type === "thinking" && block.thinking) {
              emit({
                type: "reasoning",
                sessionId: session.sessionId,
                turnId: session.activeTurnId ?? "",
                itemId: reasoningItemId ?? `rsn_${cryptoRandom()}`,
                text: block.thinking,
              });
              reasoningItemId = null;
            }
          }
          if (am.message?.usage) {
            emit({
              type: "tokenUsageUpdated",
              sessionId: session.sessionId,
              turnId: session.activeTurnId ?? "",
              usage: am.message.usage,
            });
          }
          break;
        }
        case "user": {
          const blocks = (message.message?.content ?? []) as Array<{
            type: string;
            tool_use_id?: string;
            content?: unknown;
            is_error?: boolean;
          }>;
          for (const block of blocks) {
            if (block.type === "tool_result" && block.tool_use_id) {
              emit({
                type: "toolResult",
                sessionId: session.sessionId,
                turnId: session.activeTurnId ?? "",
                toolUseId: block.tool_use_id,
                content: block.content,
                isError: Boolean(block.is_error),
              });
            }
          }
          break;
        }
        case "result": {
          const turnId = session.activeTurnId ?? "";
          const r = message as unknown as {
            subtype?: string;
            is_error: boolean;
            usage?: unknown;
            modelUsage?: unknown;
            total_cost_usd?: number;
            duration_ms?: number;
            num_turns?: number;
            result?: string;
            errors?: string[];
            permission_denials?: unknown[];
            structured_output?: unknown;
          };
          const interrupted = session.interruptRequested;
          let errors = r.errors;
          if (r.is_error && !interrupted && (!errors || errors.length === 0)) {
            const why = session.lastAssistantError
              ? `${session.lastAssistantError}${r.result ? `: ${r.result}` : ""}`
              : r.result ?? r.subtype ?? "turn failed";
            errors = [why];
          }
          emit({
            type: "turnCompleted",
            sessionId: session.sessionId,
            turnId,
            isError: r.is_error,
            usage: r.usage,
            modelUsage: r.modelUsage,
            totalCostUsd: r.total_cost_usd,
            durationMs: r.duration_ms,
            numTurns: r.num_turns,
            result: r.result,
            errors,
            permissionDenials: r.permission_denials,
            structuredOutput: r.structured_output,
            subtype: r.subtype,
            interrupted: interrupted || undefined,
            userMessageUuid: session.activeUserMessageUuid ?? undefined,
            lastMessageUuid: session.lastAssistantUuid ?? undefined,
          });
          session.activeTurnId = null;
          session.activeUserMessageUuid = null;
          session.interruptRequested = false;
          session.lastAssistantError = null;
          assistantItemId = null;
          reasoningItemId = null;
          break;
        }
      }
    }
  } catch (e) {
    const err = e instanceof Error ? e.message : String(e);
    crashReason = err;
    log("error", `session ${session.sessionId} loop crashed: ${err}`);
    if (session.activeTurnId) {
      emit({
        type: "turnCompleted",
        sessionId: session.sessionId,
        turnId: session.activeTurnId,
        isError: true,
        errors: [err],
        interrupted: session.interruptRequested || undefined,
        userMessageUuid: session.activeUserMessageUuid ?? undefined,
      });
      session.activeTurnId = null;
    }
  } finally {
    session.query = null;
    session.input.close();
    // Only remove the map entry if it is still ours: closeSession may have
    // already removed it and a new session with the same id may exist.
    const isCurrent = sessions.get(session.sessionId) === session;
    if (isCurrent) sessions.delete(session.sessionId);
    if (crashReason) rememberClosedReason(session.sessionId, crashReason);
    emit({
      type: "sessionClosed",
      sessionId: session.sessionId,
      ...(crashReason ? { reason: crashReason } : {}),
      // Closed on request or replaced by a newer session with the same id:
      // the host already knows, and must not drop the newer session.
      ...(isCurrent ? {} : { superseded: true }),
    });
    // Reject any pending bridge callbacks so the SDK does not hang.
    for (const [, p] of session.pendingPermissions) p.reject(new Error("session closed"));
    for (const [, h] of session.pendingHooks) h.reject(new Error("session closed"));
    session.pendingPermissions.clear();
    session.pendingHooks.clear();
  }
}

function cryptoRandom(): string {
  return Math.random().toString(36).slice(2, 10) + Date.now().toString(36);
}

async function requireQuery(session: Session): Promise<Query> {
  if (session.query) return session.query;
  // The loop sets session.query once identity resolution finished and
  // `query({})` returned — wait up to 10s for it.
  const start = Date.now();
  while (!session.query && Date.now() - start < 10000) {
    if (sessions.get(session.sessionId) !== session) throw new Error(noSuchSession(session.sessionId));
    await new Promise((r) => setTimeout(r, 10));
  }
  if (!session.query) throw new Error("query handle not ready");
  return session.query;
}

function handleCommand(cmd: InboundCommand): void {
  void handleCommandAsync(cmd).catch((e) => {
    const err = e instanceof Error ? e.message : String(e);
    if ("id" in cmd && typeof cmd.id === "string") {
      emit({ type: "ack", id: cmd.id, ok: false, error: err });
    } else {
      log("error", `command failed: ${err}`);
    }
  });
}

async function handleCommandAsync(cmd: InboundCommand): Promise<void> {
  switch (cmd.type) {
    case "createSession": {
      const previous = sessions.get(cmd.sessionId);
      if (previous) {
        // The host only creates a session it believes is gone, so a
        // leftover one is stale: replace it rather than wedging the thread.
        log("warn", `createSession: replacing existing session ${cmd.sessionId}`);
        sessions.delete(cmd.sessionId);
        previous.input.close();
        previous.abort.abort();
      }
      const session: Session = {
        sessionId: cmd.sessionId,
        input: new SessionInputBuffer(),
        abort: new AbortController(),
        activeTurnId: null,
        options: cmd.options ?? {},
        loopPromise: Promise.resolve(),
        sdkSessionId: null,
        query: null,
        cumulativeUsage: {},
        pendingPermissions: new Map(),
        pendingHooks: new Map(),
        interruptRequested: false,
        activeUserMessageUuid: null,
        lastAssistantUuid: null,
        lastAssistantError: null,
      };
      sessions.set(cmd.sessionId, session);
      closedReasons.delete(cmd.sessionId);
      // runSessionLoop yields before doing any work, so the session is
      // registered (and acked) before a failure can tear it down.
      session.loopPromise = runSessionLoop(session);
      emit({ type: "ack", id: cmd.id, ok: true });
      emit({ type: "sessionReady", sessionId: cmd.sessionId });
      return;
    }
    case "turn": {
      const session = sessions.get(cmd.sessionId);
      if (!session) {
        emit({ type: "ack", id: cmd.id, ok: false, error: noSuchSession(cmd.sessionId) });
        return;
      }
      if (session.activeTurnId) {
        emit({
          type: "ack",
          id: cmd.id,
          ok: false,
          error: `session has active turn ${session.activeTurnId}`,
        });
        return;
      }
      // Build the content first: a bad localImage path must fail this
      // command, not leave the session stuck with an active turn.
      const content = inputToBlocks(cmd.input);
      const userMessageUuid = randomUUID();
      session.activeTurnId = cmd.turnId;
      session.activeUserMessageUuid = userMessageUuid;
      session.lastAssistantError = null;
      session.input.push({
        type: "user",
        uuid: userMessageUuid,
        message: { role: "user", content },
        // The client is the host relaying its user's input; CLIs treat a
        // message without an origin as unattributed (fails trust gates).
        origin: HUMAN,
        parent_tool_use_id: null,
        session_id: session.sdkSessionId ?? session.sessionId,
      } as SDKUserMessage);
      emit({ type: "ack", id: cmd.id, ok: true });
      emit({ type: "turnStarted", sessionId: cmd.sessionId, turnId: cmd.turnId });
      return;
    }
    case "steerTurn": {
      const session = sessions.get(cmd.sessionId);
      if (!session) {
        emit({ type: "ack", id: cmd.id, ok: false, error: "no such session" });
        return;
      }
      if (!session.activeTurnId || session.activeTurnId !== cmd.turnId) {
        emit({
          type: "ack",
          id: cmd.id,
          ok: false,
          error: `no matching active turn (have ${session.activeTurnId ?? "none"})`,
        });
        return;
      }
      const steerContent = inputToBlocks(cmd.input);
      session.input.push({
        type: "user",
        message: { role: "user", content: steerContent },
        origin: HUMAN,
        parent_tool_use_id: null,
        session_id: session.sdkSessionId ?? session.sessionId,
      });
      emit({ type: "ack", id: cmd.id, ok: true });
      return;
    }
    case "injectItems": {
      const session = sessions.get(cmd.sessionId);
      if (!session) {
        emit({ type: "ack", id: cmd.id, ok: false, error: "no such session" });
        return;
      }
      for (const raw of cmd.items) {
        if (raw && typeof raw === "object") {
          session.input.push(raw as SDKUserMessage);
        }
      }
      emit({ type: "ack", id: cmd.id, ok: true });
      return;
    }
    case "interrupt": {
      const session = sessions.get(cmd.sessionId);
      if (!session) {
        emit({ type: "ack", id: cmd.id, ok: false, error: "no such session" });
        return;
      }
      if (session.activeTurnId) session.interruptRequested = true;
      try {
        const q = await requireQuery(session);
        await q.interrupt();
        emit({ type: "ack", id: cmd.id, ok: true });
      } catch (e) {
        // Fall back to abort if interrupt() not available or fails.
        session.abort.abort();
        session.abort = new AbortController();
        emit({
          type: "ack",
          id: cmd.id,
          ok: false,
          error: `interrupt fallback to abort: ${e instanceof Error ? e.message : String(e)}`,
        });
      }
      return;
    }
    case "compact": {
      const session = sessions.get(cmd.sessionId);
      if (!session) {
        emit({ type: "ack", id: cmd.id, ok: false, error: "no such session" });
        return;
      }
      // SDK has no programmatic compact API yet; push the user message
      // the CLI uses internally. PreCompact hook will fire if registered.
      session.input.push({
        type: "user",
        message: { role: "user", content: [{ type: "text", text: "/compact" }] },
        origin: HUMAN,
        parent_tool_use_id: null,
        session_id: session.sdkSessionId ?? session.sessionId,
      });
      emit({ type: "ack", id: cmd.id, ok: true });
      return;
    }
    case "closeSession": {
      const session = sessions.get(cmd.sessionId);
      if (!session) {
        emit({ type: "ack", id: cmd.id, ok: false, error: "no such session" });
        return;
      }
      // Drop the map entry now so an immediate createSession with the same
      // id succeeds; the loop's finally only deletes its own entry.
      sessions.delete(cmd.sessionId);
      session.input.close();
      session.abort.abort();
      emit({ type: "ack", id: cmd.id, ok: true });
      return;
    }
    case "setModel": {
      const session = sessions.get(cmd.sessionId);
      if (!session) { emit({ type: "ack", id: cmd.id, ok: false, error: "no such session" }); return; }
      const q = await requireQuery(session);
      await q.setModel(cmd.model);
      emit({ type: "ack", id: cmd.id, ok: true });
      return;
    }
    case "setPermissionMode": {
      const session = sessions.get(cmd.sessionId);
      if (!session) { emit({ type: "ack", id: cmd.id, ok: false, error: "no such session" }); return; }
      const q = await requireQuery(session);
      // Cast: we accept any string at the wire boundary so new SDK modes
      // work without sidecar churn; the SDK validates on its end.
      await q.setPermissionMode(cmd.mode as Parameters<Query["setPermissionMode"]>[0]);
      emit({ type: "ack", id: cmd.id, ok: true });
      return;
    }
    case "setMaxThinkingTokens": {
      const session = sessions.get(cmd.sessionId);
      if (!session) { emit({ type: "ack", id: cmd.id, ok: false, error: "no such session" }); return; }
      const q = await requireQuery(session);
      await q.setMaxThinkingTokens(cmd.maxThinkingTokens);
      emit({ type: "ack", id: cmd.id, ok: true });
      return;
    }
    case "setMcpServers": {
      const session = sessions.get(cmd.sessionId);
      if (!session) { emit({ type: "ack", id: cmd.id, ok: false, error: "no such session" }); return; }
      const q = await requireQuery(session);
      const result = await q.setMcpServers(cmd.servers as Record<string, McpServerConfig>);
      emit({ type: "result", id: cmd.id, ok: true, payload: result });
      return;
    }
    case "rewindFiles": {
      const session = sessions.get(cmd.sessionId);
      if (!session) { emit({ type: "ack", id: cmd.id, ok: false, error: "no such session" }); return; }
      const q = await requireQuery(session);
      const result = await q.rewindFiles(cmd.userMessageId, cmd.dryRun !== undefined ? { dryRun: cmd.dryRun } : undefined);
      emit({ type: "result", id: cmd.id, ok: true, payload: result });
      return;
    }
    case "supportedCommands": {
      const session = sessions.get(cmd.sessionId);
      if (!session) { emit({ type: "ack", id: cmd.id, ok: false, error: "no such session" }); return; }
      const q = await requireQuery(session);
      const result = await q.supportedCommands();
      emit({ type: "result", id: cmd.id, ok: true, payload: { data: result } });
      return;
    }
    case "supportedModels": {
      const session = sessions.get(cmd.sessionId);
      if (!session) { emit({ type: "ack", id: cmd.id, ok: false, error: "no such session" }); return; }
      const q = await requireQuery(session);
      const result = await q.supportedModels();
      emit({ type: "result", id: cmd.id, ok: true, payload: { data: result } });
      return;
    }
    case "mcpServerStatus": {
      const session = sessions.get(cmd.sessionId);
      if (!session) { emit({ type: "ack", id: cmd.id, ok: false, error: "no such session" }); return; }
      const q = await requireQuery(session);
      const result = await q.mcpServerStatus();
      emit({ type: "result", id: cmd.id, ok: true, payload: { data: result } });
      return;
    }
    case "accountInfo": {
      const session = sessions.get(cmd.sessionId);
      if (!session) { emit({ type: "ack", id: cmd.id, ok: false, error: "no such session" }); return; }
      const q = await requireQuery(session);
      const result = await q.accountInfo();
      emit({ type: "result", id: cmd.id, ok: true, payload: result });
      return;
    }
    case "permissionResponse": {
      // Find the session that owns this requestId — broadcast across all
      // since the Rust side knows the requestId but not necessarily the
      // sessionId until response time.
      for (const session of sessions.values()) {
        const p = session.pendingPermissions.get(cmd.requestId);
        if (!p) continue;
        session.pendingPermissions.delete(cmd.requestId);
        const r = cmd.result;
        if (r.behavior === "allow") {
          p.resolve({
            behavior: "allow",
            // Allow without updatedInput means "run it as requested".
            updatedInput: r.updatedInput ?? p.input,
            updatedPermissions: r.updatedPermissions,
            toolUseID: p.toolUseID,
          });
        } else {
          p.resolve({
            behavior: "deny",
            message: r.message,
            interrupt: r.interrupt,
            toolUseID: p.toolUseID,
          });
        }
        emit({ type: "ack", id: cmd.id, ok: true });
        return;
      }
      emit({ type: "ack", id: cmd.id, ok: false, error: "unknown permission requestId" });
      return;
    }
    case "hookResponse": {
      for (const session of sessions.values()) {
        const h = session.pendingHooks.get(cmd.requestId);
        if (!h) continue;
        session.pendingHooks.delete(cmd.requestId);
        h.resolve(cmd.output);
        emit({ type: "ack", id: cmd.id, ok: true });
        return;
      }
      emit({ type: "ack", id: cmd.id, ok: false, error: "unknown hook requestId" });
      return;
    }
    case "listSkills": {
      // Filesystem scan — same as before, but if a session exists, also
      // merge `Query.supportedCommands()` so SDK-loaded slash commands
      // appear too. We fall back to fs scan when no session is open yet.
      const cwds = cmd.cwds ?? [];
      const homes = [process.env.CLAUDE_HOME ?? join(process.env.HOME ?? "", ".claude")];
      const data: Array<{ name: string; path: string; description?: string; cwd?: string }> = [];
      for (const root of [...homes, ...cwds.map((c) => join(c, ".claude"))]) {
        const skillsDir = join(root, "skills");
        if (!existsSync(skillsDir)) continue;
        let entries: string[];
        try { entries = readdirSync(skillsDir); } catch { continue; }
        for (const entry of entries) {
          const skillPath = join(skillsDir, entry, "SKILL.md");
          if (!existsSync(skillPath)) continue;
          let description: string | undefined;
          try {
            const text = readFileSync(skillPath, "utf8");
            const match = /^description:\s*(.+)$/m.exec(text);
            if (match) description = match[1].trim();
          } catch {}
          data.push({ name: entry, path: skillPath, description });
        }
      }
      emit({ type: "result", id: cmd.id, ok: true, payload: { data } });
      return;
    }
    case "listHooks": {
      // SDK uses programmatic hooks via Options.hooks; we surface only
      // an indication of which hook events are currently bridged.
      const data: Array<{ event: string; matcher?: string; source: string; cwd?: string }> = [];
      for (const session of sessions.values()) {
        const sel = session.options.bridgeHooks;
        if (!sel) continue;
        const evs = sel === "all" ? HOOK_EVENT_NAMES : (Array.isArray(sel) ? sel : []);
        for (const event of evs) {
          data.push({ event, source: `session:${session.sessionId}` });
        }
      }
      emit({ type: "result", id: cmd.id, ok: true, payload: { data } });
      return;
    }
    case "listMcpServers": {
      // Prefer Query.mcpServerStatus() when a session is open.
      if (cmd.sessionId) {
        const session = sessions.get(cmd.sessionId);
        if (session && session.query) {
          try {
            const result = await session.query.mcpServerStatus();
            emit({ type: "result", id: cmd.id, ok: true, payload: { data: result } });
            return;
          } catch (e) {
            log("warn", `mcpServerStatus failed: ${e instanceof Error ? e.message : String(e)}`);
          }
        }
      }
      // Fallback: scan all sessions and aggregate.
      const seen = new Map<string, { name: string; status: string }>();
      for (const session of sessions.values()) {
        if (!session.query) continue;
        try {
          const list = await session.query.mcpServerStatus();
          for (const s of list) {
            seen.set(s.name, { name: s.name, status: s.status });
          }
        } catch {}
      }
      emit({ type: "result", id: cmd.id, ok: true, payload: { data: [...seen.values()] } });
      return;
    }
    case "callMcpTool": {
      // The SDK does not expose a direct MCP tool invocation; tool calls
      // go through the model loop. Approximate by returning a clear error
      // so the Rust side can convey it without dropping the request.
      emit({
        type: "ack",
        id: cmd.id,
        ok: false,
        error: "mcpServer/tool/call: not supported by Claude Agent SDK (tools dispatch through turn/start)",
      });
      return;
    }
    case "shutdown": {
      emit({ type: "ack", id: cmd.id, ok: true });
      stopAllSessionsAndExit();
      return;
    }
  }
}

/**
 * Stop every session, killing its Claude Code subprocess now instead of
 * leaving it to notice the closed pipe after we exit, then exit.
 */
function stopAllSessionsAndExit(): void {
  for (const session of sessions.values()) {
    session.abort.abort();
    session.input.close();
    try {
      session.query?.close();
    } catch {
      // already closed
    }
  }
  setTimeout(() => process.exit(0), 50);
}

// --- Entry point --------------------------------------------------------

function main(): void {
  process.stdin.on("error", (err) => {
    process.stderr.write(`stdin error: ${err}\n`);
  });
  // One stray rejection must not take every session down with it.
  process.on("unhandledRejection", (reason) => {
    log("error", `unhandled rejection: ${reason instanceof Error ? reason.stack ?? reason.message : String(reason)}`);
  });
  // An uncaught exception leaves the process in an unknown state: report
  // it and exit so the Rust side restarts a clean sidecar (sessions are
  // resumed from their SDK transcripts on the next turn).
  process.on("uncaughtException", (err) => {
    try { log("error", `uncaught exception: ${err.stack ?? err.message}`); } catch {}
    process.exit(70);
  });

  const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
  rl.on("line", (line) => {
    const trimmed = line.trim();
    if (!trimmed) return;
    let parsed: InboundCommand;
    try {
      parsed = JSON.parse(trimmed) as InboundCommand;
    } catch (e) {
      log("warn", `invalid command line: ${(e as Error).message}`);
      return;
    }
    try {
      handleCommand(parsed);
    } catch (e) {
      const err = e instanceof Error ? e.message : String(e);
      log("error", `command failed: ${err}`);
      if ("id" in parsed && typeof parsed.id === "string") {
        emit({ type: "ack", id: parsed.id, ok: false, error: err });
      }
    }
  });

  rl.on("close", stopAllSessionsAndExit);

  emit({ type: "ready" });
}

main();
