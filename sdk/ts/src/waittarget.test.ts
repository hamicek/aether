import { test, expect, beforeAll, afterAll } from "bun:test";
import { join } from "path";
import { connect, ErrorCode, type NatsConnection, type NatsError } from "nats";
import { Client, CallError } from "./client";
import { decode, encode, overloadedReply, type Envelope } from "./envelope";
import { subjects } from "./subjects";
import { createMachine, type FSMDef } from "./fsm";
import { newLogger } from "./log";
import { messageDeadline } from "./deadline";
import { callWaitingForTarget, WAIT_FIRST_PAUSE_MS } from "./waittarget";
import type { Ctx } from "./thrall";

// Tests of CallOpts.waitForTargetMs, mirroring the Go SDK's waittarget_test.go. What they pin is
// the promise that makes the option safe: a call is sent again only when nobody received it, so a
// target that did receive it - and then timed out, refused or was overloaded - handles it exactly
// once. And a wait from a handler never outlives the caller of the message the handler is handling.
// The bus tests spawn `nats-server` if present and skip otherwise; CI installs it.

type Proc = ReturnType<typeof Bun.spawn>;

const serverBin = Bun.which("nats-server");
const hasServer = serverBin !== null;
const sdk = join(import.meta.dir, "index.ts");
const deadlineModule = join(import.meta.dir, "deadline.ts");

let server: Proc | undefined;
let nc: NatsConnection | undefined;
let url = "";
const thralls: Proc[] = [];

beforeAll(async () => {
  if (!hasServer) return;
  const port = 20000 + Math.floor(Math.random() * 1000);
  server = Bun.spawn([serverBin!, "-a", "127.0.0.1", "-p", String(port)], { stdout: "ignore", stderr: "ignore" });
  url = `nats://127.0.0.1:${port}`;
  for (let i = 0; i < 50; i++) {
    try {
      nc = await connect({ servers: url });
      return;
    } catch {
      await Bun.sleep(100);
    }
  }
  throw new Error("nats-server did not start");
});

afterAll(async () => {
  for (const p of thralls) p.kill();
  if (nc) await nc.close();
  server?.kill();
});

async function failure(call: Promise<unknown>): Promise<unknown> {
  try {
    await call;
  } catch (err) {
    return err;
  }
  throw new Error("the call did not fail");
}

// notices counts the onWaitingForTarget notifications and checks they name the target.
function notices(target: string) {
  const seen: number[] = [];
  return {
    seen,
    onWaitingForTarget: (t: string, waitedMs: number) => {
      expect(t).toBe(target);
      expect(waitedMs).toBeGreaterThanOrEqual(0);
      seen.push(waitedMs);
    },
  };
}

// stub answers calls on a thrall's call subject with reply, and counts what it received.
function stub(app: string, name: string, reply?: (req: Envelope) => Envelope) {
  const received: Envelope[] = [];
  const sub = nc!.subscribe(subjects.call(app, name), {
    callback: (_err, msg) => {
      const req = decode(msg.data);
      received.push(req);
      if (reply) msg.respond(encode(reply(req)));
    },
  });
  return { received, stop: () => sub.unsubscribe() };
}

const ok = (req: Envelope): Envelope => ({ v: 1, id: req.id, kind: "reply", status: "ok", payload: "up" });

// TIMING_SLACK_MS is what a timing assertion allows on top of the ideal: timers overrun, and a
// loaded CI runner overruns them more.
const TIMING_SLACK_MS = 300;
// A timer may fire a moment early by the clock the tests measure with, which counts whole milliseconds.
const TIMER_EARLY_MS = 10;

const noResponders = () => Object.assign(new Error("503"), { code: ErrorCode.NoResponders });

test("a target that comes up a second later is reached, and the caller is told it waits", async () => {
  if (!hasServer) return;
  let target: ReturnType<typeof stub> | undefined;
  const comesUp = setTimeout(() => (target = stub("os", "registry", ok)), 1000);
  const told = notices("registry");
  const start = Date.now();
  try {
    const got = await new Client(nc!, "os").call<string>("registry", "lookup", {}, { waitForTargetMs: 3000, trace: "boot-1", ...told });
    expect(got).toBe("up");
    expect(Date.now() - start).toBeGreaterThanOrEqual(1000 - TIMER_EARLY_MS);
    expect(told.seen.length).toBeGreaterThan(0);
    expect(target!.received.map((r) => r.trace)).toEqual(["boot-1"]); // the call that got through carries the caller's trace
  } finally {
    clearTimeout(comesUp);
    target?.stop();
  }
});

test("a target that comes up after the last full pause is reached by the attempt when the wait ends", async () => {
  if (!hasServer) return;
  // Attempts at 0, 0.1, 0.3, 0.7 and 1.5 s miss it; the pause after 1.5 s is cut to end with the
  // wait at 2 s, where it is found.
  let target: ReturnType<typeof stub> | undefined;
  const comesUp = setTimeout(() => (target = stub("os", "late", ok)), 1600);
  try {
    expect(await new Client(nc!, "os").call<string>("late", "lookup", {}, { waitForTargetMs: 2000 })).toBe("up");
  } finally {
    clearTimeout(comesUp);
    target?.stop();
  }
}, 10_000);

test("a target that never comes up: after the wait, the same no responders as without it", async () => {
  if (!hasServer) return;
  const maxWait = 700;
  const told = notices("ghost");
  const start = Date.now();
  const err = (await failure(new Client(nc!, "os").call("ghost", "anything", {}, { waitForTargetMs: maxWait, ...told }))) as NatsError;
  const waited = Date.now() - start;
  expect(err).not.toBeInstanceOf(CallError);
  expect(err.code).toBe(ErrorCode.NoResponders);
  expect(waited).toBeGreaterThanOrEqual(maxWait - TIMER_EARLY_MS);
  expect(waited).toBeLessThanOrEqual(maxWait + TIMING_SLACK_MS);
  expect(told.seen.length).toBeGreaterThan(0);
});

test("a timeout is not retried: the target handles the call once", async () => {
  if (!hasServer) return;
  const slow = stub("os", "slow"); // receives, never answers
  const told = notices("slow");
  try {
    await nc!.flush();
    const start = Date.now();
    const err = (await failure(new Client(nc!, "os").call("slow", "write", {}, { timeoutMs: 200, waitForTargetMs: 3000, ...told }))) as NatsError;
    expect(err.code).toBe(ErrorCode.Timeout);
    expect(Date.now() - start).toBeLessThan(200 + TIMING_SLACK_MS);
    await Bun.sleep(2 * WAIT_FIRST_PAUSE_MS); // let a retry, if one were sent, arrive before counting
    expect(slow.received.length).toBe(1);
    expect(told.seen).toEqual([]);
  } finally {
    slow.stop();
  }
});

test("an error reply is not retried: a refusal and an overload come back after one attempt", async () => {
  if (!hasServer) return;
  const account = stub("os", "account", (req) =>
    req.op === "flood"
      ? overloadedReply(req, 1, 1)
      : { v: 1, id: req.id, kind: "reply", status: "error", error: { type: "refused", code: "insufficient_funds", message: "no", retryable: false } },
  );
  try {
    await nc!.flush();
    const client = new Client(nc!, "os");
    const refused = (await failure(client.call("account", "withdraw", {}, { waitForTargetMs: 3000 }))) as CallError;
    expect(refused.refused).toBe(true);
    const flooded = (await failure(client.call("account", "flood", {}, { waitForTargetMs: 3000 }))) as CallError;
    expect(flooded.overloaded).toBe(true);
    await Bun.sleep(2 * WAIT_FIRST_PAUSE_MS);
    expect(account.received.map((r) => r.op)).toEqual(["withdraw", "flood"]);
  } finally {
    account.stop();
  }
});

test("without the option a missing target fails at once, and a notification alone does not wait", async () => {
  if (!hasServer) return;
  const told = notices("ghost");
  const start = Date.now();
  const err = (await failure(new Client(nc!, "os").call("ghost", "anything", {}, told))) as NatsError;
  expect(err.code).toBe(ErrorCode.NoResponders);
  expect(Date.now() - start).toBeLessThan(WAIT_FIRST_PAUSE_MS);
  expect(told.seen).toEqual([]);
});

// The clock thrall reports what its Ctx carries, relays a call to a target that never comes up,
// reporting on test.relayed how that wait ended, and fetches from the target named in the payload,
// waiting for it. It runs as a process of its own, as a thrall does.
const clockThrall = `import { start } from ${JSON.stringify(sdk)};
import { messageDeadline } from ${JSON.stringify(deadlineModule)};
await start({
  name: process.env.AETHER_NAME,
  init: () => -1,
  handleCall: {
    deadline: (_p, s, ctx) => [messageDeadline(ctx) ?? 0, s],
    cast_deadline: (_p, s) => [s, s],
    relay: async (_p, s, ctx) => {
      const started = Date.now();
      let code = "ok";
      try {
        await ctx.call("ghost", "anything", {}, { waitForTargetMs: 60000 });
      } catch (err) {
        code = String(err?.code ?? err);
      }
      ctx.nats.publish("test.relayed", new TextEncoder().encode(JSON.stringify({ code, waitedMs: Date.now() - started })));
      return [code, s];
    },
    fetch: async (p, s, ctx) => [await ctx.call(p.target, "lookup", {}, { waitForTargetMs: 60000 }), s],
  },
  handleCast: { observe: (_p, _s, ctx) => messageDeadline(ctx) ?? 0 },
});`;

async function startClock(name: string): Promise<Client> {
  thralls.push(
    Bun.spawn(["bun", "--eval", clockThrall], {
      env: { ...(process.env as Record<string, string>), AETHER_NATS_URL: url, AETHER_APP: "os", AETHER_NAME: name, AETHER_LOG_LEVEL: "error" },
      stdout: "ignore",
      stderr: "inherit",
    }),
  );
  const client = new Client(nc!, "os");
  await client.call(name, "deadline", {}, { waitForTargetMs: 10000 });
  return client;
}

test("a handler's ctx carries the deadline of its call, and a cast after it none", async () => {
  if (!hasServer) return;
  const clock = await startClock("clock");
  const sent = Date.now();
  const seen = await clock.call<number>("clock", "deadline", {}, { timeoutMs: 2000 });
  expect(seen).toBeGreaterThanOrEqual(sent + 2000);
  expect(seen).toBeLessThanOrEqual(Date.now() + 2000);

  clock.cast("clock", "observe");
  // One mailbox: the call below is handled after the cast.
  expect(await clock.call<number>("clock", "cast_deadline")).toBe(0);
}, 20_000);

test("a wait from a handler ends at the deadline of the message it handles", async () => {
  if (!hasServer) return;
  const relay = await startClock("relay");
  const relayed = nc!.subscribe("test.relayed", { max: 1, timeout: 5000 });
  await nc!.flush();

  const callerTimeout = 500;
  // The relay's own caller gives up after callerTimeout; how that call ends does not matter here.
  await relay.call("relay", "relay", {}, { timeoutMs: callerTimeout }).catch(() => undefined);

  for await (const msg of relayed) {
    const got = JSON.parse(new TextDecoder().decode(msg.data)) as { code: string; waitedMs: number };
    expect(got.code).toBe(ErrorCode.NoResponders);
    expect(got.waitedMs).toBeLessThanOrEqual(callerTimeout); // it gave up once no attempt fit before the deadline
  }
}, 20_000);

test("a wait from a handler reaches a target that comes up before the message's deadline", async () => {
  if (!hasServer) return;
  // The deadline of the message being handled bounds the wait, it does not cancel it.
  const fetcher = await startClock("fetcher");
  let target: ReturnType<typeof stub> | undefined;
  const comesUp = setTimeout(() => (target = stub("os", "booting", ok)), 300);
  try {
    // The fetcher's caller waits 2 s: ample for the target that comes up after 300 ms.
    expect(await fetcher.call<string>("fetcher", "fetch", { target: "booting" }, { timeoutMs: 2000 })).toBe("up");
    expect(target!.received.length).toBe(1);
  } finally {
    clearTimeout(comesUp);
    target?.stop();
  }
}, 20_000);

test("an FSM call event carries its deadline; a cast and a timeout event after it none", async () => {
  const seen: (number | undefined)[] = [];
  const ctx = { trace: "", msgId: "" } as Ctx;
  const record = (_ev: unknown, d: number, ctx: Ctx) => {
    seen.push(messageDeadline(ctx));
    return { next: "armed", data: d };
  };
  const def: FSMDef<number> = {
    name: "clock",
    initial: "idle",
    init: () => 0,
    states: {
      idle: { on: { ping: { fn: record } } },
      armed: { timeout: { after: 30, op: "tick" }, on: { tick: { fn: (_ev, d, ctx) => (record(_ev, d, ctx), { next: "idle", data: d }) } } },
    },
  };
  const log = newLogger({ component: "test" }, { level: "error", format: "json", write: () => {} });
  const m = createMachine(def, ctx, 0, log);
  const deadline = Date.now() + 60_000;

  await m.send({ op: "ping", payload: {}, kind: "call" }, { v: 1, id: "c-1", kind: "call", op: "ping", deadline }, () => {});
  expect(seen).toEqual([deadline]);
  await Bun.sleep(80); // the armed state's timeout fires: an event nobody waits for
  expect(seen).toEqual([deadline, undefined]);

  await m.send({ op: "ping", payload: {}, kind: "cast" }, { v: 1, id: "c-2", kind: "cast", op: "ping", deadline });
  expect(seen[2]).toBeUndefined();
  m.stop();
});

test("the pauses double from 100 ms up to a second, and the last attempt is made when the wait ends", async () => {
  const wait = 2800;
  const attempts: number[] = [];
  const missing = noResponders();
  const err = await failure(
    callWaitingForTarget("ghost", { waitMs: wait }, async () => {
      attempts.push(performance.now());
      throw missing;
    }),
  );
  expect(err).toBe(missing);
  // Attempts at 0, 0.1, 0.3, 0.7, 1.5 and 2.5 s, then the last pause is cut to end with the wait.
  const want = [100, 200, 400, 800, 1000];
  expect(attempts.length).toBe(want.length + 2);
  want.forEach((pause, i) => {
    const gap = attempts[i + 1]! - attempts[i]!;
    expect(gap).toBeGreaterThanOrEqual(pause - 2); // a timer may fire a millisecond early
    expect(gap).toBeLessThanOrEqual(pause + 150);
  });
  const last = attempts[attempts.length - 1]! - attempts[0]!;
  expect(last).toBeGreaterThanOrEqual(wait - 10);
  expect(last).toBeLessThanOrEqual(wait + 150);
}, 10_000);

test("an async notification is awaited before the next attempt, and what it rejects with ends the call", async () => {
  const events: string[] = [];
  await failure(
    callWaitingForTarget(
      "ghost",
      {
        waitMs: 400,
        onWaiting: async () => {
          await Bun.sleep(150); // longer than the first pause: a call that did not await it would try again first
          events.push("notified");
        },
      },
      async () => {
        events.push("attempt");
        throw noResponders();
      },
    ),
  );
  // Every pause starts only once the notification has finished.
  expect(events.length).toBeGreaterThanOrEqual(3);
  events.forEach((event, i) => expect(event).toBe(i % 2 === 0 ? "attempt" : "notified"));

  const refused = new Error("the console is gone");
  const err = await failure(
    callWaitingForTarget("ghost", { waitMs: 1000, onWaiting: async () => Promise.reject(refused) }, async () => {
      throw noResponders();
    }),
  );
  expect(err).toBe(refused);
});
