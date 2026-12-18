import { test, expect } from "bun:test";
import type { NatsConnection } from "nats";
import { startChild, stopChild, call, cast, useConnection, type SpawnSpec } from "./client";
import { decode, encode, type Envelope } from "./envelope";

// fakeLord returns a NatsConnection whose request() decodes the ctl envelope, hands it
// to `reply`, and returns the reply envelope - so the client side is tested without a
// real NATS server. `seen` captures the subject and request for assertions.
function fakeLord(
  reply: (req: Envelope) => Envelope,
  seen?: (subject: string, req: Envelope) => void,
): NatsConnection {
  return {
    request: async (subject: string, data: Uint8Array) => {
      const req = decode(data);
      seen?.(subject, req);
      return { data: encode(reply(req)) };
    },
  } as unknown as NatsConnection;
}

test("startChild sends a spawn ctl on aether._lord.ctl and returns the name", async () => {
  let subject = "";
  let req: Envelope = { v: 1, kind: "ctl" };
  const nc = fakeLord(
    (r) => ({ v: 1, id: r.id, kind: "reply", status: "ok", payload: { name: (r.payload as { name: string }).name } }),
    (s, r) => {
      subject = s;
      req = r;
    },
  );

  const name = await startChild(nc, { name: "worker-1", cmd: "./w", restart: "transient", durable: true });

  expect(name).toBe("worker-1");
  expect(subject).toBe("aether._lord.ctl");
  expect(req.kind).toBe("ctl");
  expect(req.op).toBe("spawn");
  const spec = req.payload as { cmd: string; restart: string; durable: boolean };
  expect(spec.cmd).toBe("./w");
  expect(spec.restart).toBe("transient");
  expect(spec.durable).toBe(true);
});

test("startChild carries the mailbox limits in their wire names, and only when set", async () => {
  const sent: Envelope[] = [];
  const nc = fakeLord(
    (r) => ({ v: 1, id: r.id, kind: "reply", status: "ok", payload: { name: (r.payload as { name: string }).name } }),
    (_, r) => sent.push(r),
  );

  await startChild(nc, { name: "worker-1", cmd: "./w", durable: true, mailboxMax: 100, mailboxMaxBytes: 1048576, maxDeliver: 3 });
  await startChild(nc, { name: "worker-2", cmd: "./w" });

  expect(sent[0]!.payload).toEqual({ name: "worker-1", cmd: "./w", durable: true, mailbox_max: 100, mailbox_max_bytes: 1048576, max_deliver: 3 });
  expect(sent[1]!.payload).toEqual({ name: "worker-2", cmd: "./w" });
});

test("startChild sends an argv as exec, without a cmd", async () => {
  const sent: Envelope[] = [];
  const nc = fakeLord(
    (r) => ({ v: 1, id: r.id, kind: "reply", status: "ok", payload: { name: (r.payload as { name: string }).name } }),
    (_, r) => sent.push(r),
  );

  await startChild(nc, { name: "worker-1", exec: ["/bin/worker", "two words", "$HOME"] });

  expect(sent[0]!.payload).toEqual({ name: "worker-1", exec: ["/bin/worker", "two words", "$HOME"] });
});

test("SpawnSpec takes exactly one of cmd and exec", () => {
  // Checked by the compiler (tsc --noEmit): an unused @ts-expect-error is an error there.
  const shell: SpawnSpec = { name: "w", cmd: "./w" };
  const argv: SpawnSpec = { name: "w", exec: ["./w"] };
  // @ts-expect-error neither cmd nor exec
  const neither: SpawnSpec = { name: "w" };
  // @ts-expect-error both cmd and exec
  const both: SpawnSpec = { name: "w", cmd: "./w", exec: ["./w"] };

  expect([shell, argv, neither, both].map((s) => s.name)).toEqual(["w", "w", "w", "w"]);
});

test("stopChild sends a stop ctl with the name", async () => {
  let op = "";
  let name = "";
  const nc = fakeLord((r) => {
    op = r.op ?? "";
    name = (r.payload as { name: string }).name;
    return { v: 1, id: r.id, kind: "reply", status: "ok" };
  });

  await stopChild(nc, "worker-1");

  expect(op).toBe("stop");
  expect(name).toBe("worker-1");
});

test("startChild throws on the lord's error reply", async () => {
  const nc = fakeLord((r) => ({
    v: 1,
    id: r.id,
    kind: "reply",
    status: "error",
    error: { type: "spawn_failed", message: "lord is draining", retryable: false },
  }));

  await expect(startChild(nc, { name: "worker-1", cmd: "./w" })).rejects.toThrow(/draining/);
});

test("startChild resolves when the lord answers ok for an already-running child (idempotent)", async () => {
  // Client-side contract: when the lord answers ok (its idempotent no-op reply), the
  // client resolves the name rather than throwing - so an owner can call startChild
  // blindly from init. The lord's no-op logic itself is covered by the Go integration test.
  const nc = fakeLord((r) => ({
    v: 1,
    id: r.id,
    kind: "reply",
    status: "ok",
    payload: { name: (r.payload as { name: string }).name },
  }));

  await expect(startChild(nc, { name: "worker-1", cmd: "./w" })).resolves.toBe("worker-1");
});

test("startChild propagates a request timeout", async () => {
  const nc = {
    request: async () => {
      throw new Error("TIMEOUT");
    },
  } as unknown as NatsConnection;

  await expect(startChild(nc, { name: "x", cmd: "./x" }, { timeoutMs: 100 })).rejects.toThrow();
});

test("call stamps a provided trace and mints one when absent", async () => {
  let seen: Envelope = { v: 1, kind: "call" };
  const nc = {
    request: async (_s: string, d: Uint8Array) => {
      seen = decode(d);
      return { data: encode({ v: 1, id: seen.id, kind: "reply", status: "ok", payload: {} }) };
    },
  } as unknown as NatsConnection;
  useConnection(nc);

  await call("t", "op", {}, { trace: "T-1" });
  expect(seen.trace).toBe("T-1");

  await call("t", "op", {});
  expect((seen.trace ?? "").length).toBeGreaterThan(0);
  expect(seen.trace).not.toBe("T-1");
});

test("cast stamps a provided trace", () => {
  let seen: Envelope = { v: 1, kind: "cast" };
  const nc = {
    publish: (_s: string, d: Uint8Array) => {
      seen = decode(d);
    },
  } as unknown as NatsConnection;
  useConnection(nc);

  cast("t", "op", {}, { trace: "T-2" });
  expect(seen.trace).toBe("T-2");
});
