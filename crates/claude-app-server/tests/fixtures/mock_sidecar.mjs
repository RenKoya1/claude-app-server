// Stand-in for the TypeScript sidecar used by the integration tests: same
// IPC frames, no SDK, no model calls. Behaviour is driven by the turn text:
//   "crash-session"  -> the session loop dies mid-turn (with a reason)
//   "exit-process"   -> the whole sidecar process exits mid-turn
//   "slow"           -> completes after 1.5s
//   anything else    -> streams "echo: <text>" and completes
// Every createSession / turnCompleted is appended to $MOCK_LOG as JSON.
import readline from "node:readline";
import { appendFileSync } from "node:fs";
import { randomUUID } from "node:crypto";

const sessions = new Map();
const emit = (e) => process.stdout.write(JSON.stringify(e) + "\n");
const record = (e) => {
  if (process.env.MOCK_LOG) appendFileSync(process.env.MOCK_LOG, JSON.stringify(e) + "\n");
};

function complete(sessionId, turnId, text) {
  const lastMessageUuid = randomUUID();
  const ev = {
    type: "turnCompleted",
    sessionId,
    turnId,
    isError: false,
    result: `echo: ${text}`,
    userMessageUuid: randomUUID(),
    lastMessageUuid,
  };
  record(ev);
  emit(ev);
  const s = sessions.get(sessionId);
  if (s) s.activeTurnId = null;
}

const rl = readline.createInterface({ input: process.stdin });
rl.on("line", (line) => {
  const cmd = JSON.parse(line);
  switch (cmd.type) {
    case "createSession": {
      record({ type: "createSession", sessionId: cmd.sessionId, options: cmd.options ?? {} });
      sessions.set(cmd.sessionId, { activeTurnId: null });
      return emit({ type: "ack", id: cmd.id, ok: true });
    }
    case "turn": {
      const s = sessions.get(cmd.sessionId);
      if (!s) return emit({ type: "ack", id: cmd.id, ok: false, error: "no such session" });
      s.activeTurnId = cmd.turnId;
      emit({ type: "ack", id: cmd.id, ok: true });
      emit({ type: "turnStarted", sessionId: cmd.sessionId, turnId: cmd.turnId });
      const text = cmd.input.map((c) => c.text ?? "").join("");
      if (text === "crash-session") {
        setTimeout(() => {
          emit({ type: "turnCompleted", sessionId: cmd.sessionId, turnId: cmd.turnId, isError: true, errors: ["simulated CLI crash"] });
          sessions.delete(cmd.sessionId);
          emit({ type: "sessionClosed", sessionId: cmd.sessionId, reason: "simulated CLI crash" });
        }, 30);
      } else if (text === "exit-process") {
        setTimeout(() => process.exit(3), 30);
      } else {
        const delay = text === "slow" ? 1500 : 10;
        setTimeout(() => {
          emit({ type: "assistantDelta", sessionId: cmd.sessionId, turnId: cmd.turnId, itemId: "m1", delta: "echo: " });
          emit({ type: "assistantMessage", sessionId: cmd.sessionId, turnId: cmd.turnId, itemId: "m1", text: `echo: ${text}` });
          complete(cmd.sessionId, cmd.turnId, text);
        }, delay);
      }
      return;
    }
    case "closeSession": {
      const existed = sessions.delete(cmd.sessionId);
      emit({ type: "ack", id: cmd.id, ok: true });
      if (existed) emit({ type: "sessionClosed", sessionId: cmd.sessionId, superseded: true });
      return;
    }
    case "shutdown":
      emit({ type: "ack", id: cmd.id, ok: true });
      return setTimeout(() => process.exit(0), 10);
    default:
      return emit({ type: "ack", id: cmd.id, ok: true });
  }
});
rl.on("close", () => process.exit(0));
emit({ type: "ready" });
