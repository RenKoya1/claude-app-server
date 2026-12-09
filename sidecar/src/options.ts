/**
 * Small pure helpers extracted from index.ts so they can be unit tested in
 * isolation, without importing index.ts itself (which runs `main()` and
 * attaches stdio listeners as a side effect of module load).
 */

/**
 * Resolve `options.pathToClaudeCodeExecutable` for the SDK. An explicit
 * value already present in the client-supplied session options always
 * wins. Otherwise fall back to `CLAUDE_CODE_EXECUTABLE` so deployments
 * where the SDK's bundled native CLI binary isn't available (e.g.
 * installed with `--omit=optional`) can point at a system `claude`
 * without patching `node_modules` or hardcoding a path in source.
 *
 * Returns `undefined` when neither is set, which preserves the SDK's
 * existing default (its own bundled/discovered executable).
 */
export function resolvePathToClaudeCodeExecutable(
  explicit: unknown,
  env: NodeJS.ProcessEnv,
): string | undefined {
  if (explicit !== undefined) return explicit as string;
  const fromEnv = env.CLAUDE_CODE_EXECUTABLE;
  return fromEnv ? fromEnv : undefined;
}

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export function isUuid(value: unknown): value is string {
  return typeof value === "string" && UUID_RE.test(value);
}

/**
 * The SDK maps an omitted `systemPrompt` to "" (no system prompt at all).
 * For an app server driving a coding agent the sensible default is Claude
 * Code's own prompt, so `undefined` and `null` both select the
 * `claude_code` preset. Anything else (a string, or an explicit preset
 * object with `append`) is passed through untouched.
 */
export function resolveSystemPrompt(value: unknown): unknown {
  if (value === undefined || value === null) {
    return { type: "preset", preset: "claude_code" };
  }
  return value;
}

export interface SessionIdentityInputs {
  /** Raw client options; an explicit resume/sessionId/continue wins. */
  raw: Record<string, unknown>;
  /** SDK session UUID derived from the thread id. */
  sessionUuid?: unknown;
  /** Thread was forked: SDK session UUID of the source thread. */
  forkFromUuid?: unknown;
  /** Resume only up to this message UUID (the thread's newest turn). */
  resumeAtUuid?: unknown;
  /** Does an SDK transcript for this session id exist? */
  exists: (sessionUuid: string) => Promise<boolean>;
}

/**
 * Decide how the SDK session for a thread is opened, so the model keeps
 * its conversation across server restarts and session recreates:
 *
 *   - transcript for `sessionUuid` exists  -> `resume` it
 *   - forked thread, source transcript exists -> fork into `sessionUuid`
 *   - otherwise                             -> new session with `sessionId`
 *
 * Starting a session with an existing `sessionId`, or resuming a missing
 * one, makes the CLI fail, so the existence check is required. Returns
 * the option keys to merge into the SDK `Options`.
 */
export async function resolveSessionIdentity(
  inputs: SessionIdentityInputs,
): Promise<Record<string, unknown>> {
  const { raw, sessionUuid, forkFromUuid, resumeAtUuid, exists } = inputs;
  if (raw.resume !== undefined || raw.sessionId !== undefined || raw.continue !== undefined) {
    return {};
  }
  if (!isUuid(sessionUuid)) return {};
  const resumeAt = isUuid(resumeAtUuid) ? { resumeSessionAt: resumeAtUuid } : {};
  if (await exists(sessionUuid)) {
    return { resume: sessionUuid, ...resumeAt };
  }
  if (isUuid(forkFromUuid) && (await exists(forkFromUuid))) {
    return { resume: forkFromUuid, forkSession: true, sessionId: sessionUuid, ...resumeAt };
  }
  return { sessionId: sessionUuid };
}
