import { test } from "node:test";
import assert from "node:assert/strict";
import { resolvePathToClaudeCodeExecutable } from "./options.js";

test("env var unset, no explicit value -> undefined (SDK default unchanged)", () => {
  const result = resolvePathToClaudeCodeExecutable(undefined, {});
  assert.equal(result, undefined);
});

test("env var set, no explicit value -> env var value reaches the SDK options", () => {
  const result = resolvePathToClaudeCodeExecutable(undefined, {
    CLAUDE_CODE_EXECUTABLE: "/opt/homebrew/bin/claude",
  });
  assert.equal(result, "/opt/homebrew/bin/claude");
});

test("explicit value takes precedence over env var", () => {
  const result = resolvePathToClaudeCodeExecutable("/explicit/path/claude", {
    CLAUDE_CODE_EXECUTABLE: "/opt/homebrew/bin/claude",
  });
  assert.equal(result, "/explicit/path/claude");
});

test("explicit value used as-is when env var is unset", () => {
  const result = resolvePathToClaudeCodeExecutable("/explicit/path/claude", {});
  assert.equal(result, "/explicit/path/claude");
});

test("empty env var is treated as unset", () => {
  const result = resolvePathToClaudeCodeExecutable(undefined, {
    CLAUDE_CODE_EXECUTABLE: "",
  });
  assert.equal(result, undefined);
});

import { resolveSessionIdentity, resolveSystemPrompt, isUuid } from "./options.js";

const A = "01a258a1-1111-7222-8333-000000000001";
const B = "01a258a1-1111-7222-8333-000000000002";
const M = "11111111-2222-4333-8444-555555555555";
const existsIn = (...ids: string[]) => async (id: string) => ids.includes(id);

test("system prompt: undefined/null -> claude_code preset, others pass through", () => {
  assert.deepEqual(resolveSystemPrompt(undefined), { type: "preset", preset: "claude_code" });
  assert.deepEqual(resolveSystemPrompt(null), { type: "preset", preset: "claude_code" });
  assert.equal(resolveSystemPrompt("be terse"), "be terse");
  const preset = { type: "preset", preset: "claude_code", append: "x" };
  assert.equal(resolveSystemPrompt(preset), preset);
});

test("isUuid accepts v7 and rejects thread ids", () => {
  assert.equal(isUuid(A), true);
  assert.equal(isUuid(`thr_${A}`), false);
  assert.equal(isUuid(undefined), false);
});

test("identity: new thread -> fixed sessionId", async () => {
  assert.deepEqual(await resolveSessionIdentity({ raw: {}, sessionUuid: A, exists: existsIn() }), { sessionId: A });
});

test("identity: existing transcript -> resume", async () => {
  assert.deepEqual(await resolveSessionIdentity({ raw: {}, sessionUuid: A, exists: existsIn(A) }), { resume: A });
});

test("identity: rolled back -> resume with resumeSessionAt", async () => {
  assert.deepEqual(
    await resolveSessionIdentity({ raw: {}, sessionUuid: A, resumeAtUuid: M, exists: existsIn(A) }),
    { resume: A, resumeSessionAt: M },
  );
});

test("identity: fork -> resume source + forkSession into our id", async () => {
  assert.deepEqual(
    await resolveSessionIdentity({ raw: {}, sessionUuid: B, forkFromUuid: A, exists: existsIn(A) }),
    { resume: A, forkSession: true, sessionId: B },
  );
});

test("identity: fork whose own transcript already exists -> plain resume", async () => {
  assert.deepEqual(
    await resolveSessionIdentity({ raw: {}, sessionUuid: B, forkFromUuid: A, exists: existsIn(A, B) }),
    { resume: B },
  );
});

test("identity: fork source missing -> fresh session", async () => {
  assert.deepEqual(
    await resolveSessionIdentity({ raw: {}, sessionUuid: B, forkFromUuid: A, exists: existsIn() }),
    { sessionId: B },
  );
});

test("identity: client-supplied resume/sessionId/continue wins", async () => {
  for (const raw of [{ resume: "x" }, { sessionId: "y" }, { continue: true }]) {
    assert.deepEqual(await resolveSessionIdentity({ raw, sessionUuid: A, exists: existsIn(A) }), {});
  }
});

test("identity: no / invalid uuid -> SDK default", async () => {
  assert.deepEqual(await resolveSessionIdentity({ raw: {}, sessionUuid: "thr_x", exists: existsIn() }), {});
  assert.deepEqual(await resolveSessionIdentity({ raw: {}, exists: existsIn() }), {});
});
