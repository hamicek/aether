import { test, expect } from "bun:test";
import { escalate, EscalateError, asEscalate, exitEscalated, type EscalationExit } from "./thrall";
import type { Fields, Logger } from "./log";

// escalate() throws the typed EscalateError carrying its reason - the "let it crash" signal a
// handler raises instead of a plain error. The full dispatch -> reply -> exit -> restart
// behavior is proven end-to-end in the Go lord integration tests (a real re-exec'd thrall).
test("escalate throws an EscalateError with its reason", () => {
  try {
    escalate("mailbox poisoned");
    throw new Error("escalate did not throw");
  } catch (err) {
    expect(err).toBeInstanceOf(EscalateError);
    expect((err as EscalateError).reason).toBe("mailbox poisoned");
    expect((err as EscalateError).message).toBe("escalate: mailbox poisoned");
  }
});

// asEscalate recognizes an escalation and returns null for anything else, so dispatch tells a
// crash request apart from an ordinary handler error.
test("asEscalate distinguishes an escalation from a plain error", () => {
  expect(asEscalate(new EscalateError("boom"))?.reason).toBe("boom");
  expect(asEscalate(new Error("just a handler error"))).toBeNull();
  expect(asEscalate("not even an error")).toBeNull();
  expect(asEscalate(null)).toBeNull();
});

// crashPath is what exitEscalated takes, with a logger that keeps what it was told and a stand-in
// for the process exit.
function crashPath(dyingBreath: () => Promise<void>) {
  const logged: Array<{ level: string; msg: string; fields?: Fields }> = [];
  const keep = (level: string) => (msg: string, fields?: Fields) => void logged.push({ level, msg, fields });
  const log: Logger = { debug: keep("debug"), info: keep("info"), warn: keep("warn"), error: keep("error"), with: () => log };
  const lastErrors: string[] = [];
  const exits: number[] = [];
  const path: EscalationExit = { log, setLastError: (msg) => void lastErrors.push(msg), dyingBreath, exit: (code) => void exits.push(code) };
  return { path, logged, lastErrors, exits };
}

// An escalation ends the process whatever fails on the way out: a durable cast whose acknowledgement
// the server rejects must not leave the thrall running on (the durable reader would only log the
// rejection and carry on), and the lord still learns the reason from the dying breath.
test("an escalated durable cast whose acknowledgement fails still records the reason, breathes its last and exits", async () => {
  const steps: string[] = [];
  const { path, logged, lastErrors, exits } = crashPath(async () => void steps.push("dying breath"));
  const ackDurable = async () => {
    steps.push("ack");
    throw new Error("ack rejected");
  };

  await exitEscalated("cast", "work", new EscalateError("poisoned"), path, ackDurable);

  expect(steps).toEqual(["ack", "dying breath"]);
  expect(lastErrors).toEqual(["escalated: poisoned"]);
  expect(exits).toEqual([1]);
  expect(logged.map((l) => [l.level, l.msg])).toEqual([
    ["error", "acknowledging the escalated durable cast failed; the server will deliver it again"],
    ["error", "cast handler escalated - self-terminating for restart"],
  ]);
  expect(logged[0]!.fields).toMatchObject({ op: "work", err: "Error: ack rejected" });
});

test("an escalation exits even when the dying breath fails, on the call path and the cast path alike", async () => {
  for (const kind of ["call", "cast"] as const) {
    const { path, logged, lastErrors, exits } = crashPath(async () => {
      throw new Error("connection closed");
    });
    const ackDurable = kind === "cast" ? async () => {} : undefined;

    await exitEscalated(kind, "work", new EscalateError("broken"), path, ackDurable);

    expect(lastErrors).toEqual(["escalated: broken"]);
    expect(exits).toEqual([1]);
    expect(logged.map((l) => l.level)).toEqual(["warn", "error"]);
    expect(logged[1]!.msg).toBe(`${kind === "call" ? "handler" : "cast handler"} escalated - self-terminating for restart`);
  }
});

test("a dying breath that throws before it returns a promise does not stop the exit either", async () => {
  const { path, exits } = crashPath(() => {
    throw new Error("publish on a closed connection");
  });
  await exitEscalated("call", "work", new EscalateError("broken"), path);
  expect(exits).toEqual([1]);
});
