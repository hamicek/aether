import { test, expect, beforeAll, afterAll, describe } from "bun:test";
import { mkdtempSync, rmSync } from "fs";
import { tmpdir } from "os";
import { join } from "path";
import { connect, ErrorCode, RetentionPolicy, StorageType, type NatsConnection, type Subscription } from "nats";
import { Client } from "./client";
import { messageCtx, newCtx } from "./ctx";
import { createEventBus } from "./event";
import { decode, encode, type Envelope } from "./envelope";
import { newLogger } from "./log";
import { subjects } from "./subjects";
import { okReply, type Ctx } from "./thrall";

// Tests of the Ctx passed to init, which a thrall may keep for work of its own, mirroring the Go
// SDK's initctx_test.go. What they pin is that it belongs to no message: whatever the thrall is
// handling or has handled, a call through the kept Ctx waits as long as it was asked to and carries a
// trace of its own. And the other way round: the Ctx of a handler belongs to its message for good.
// The bus tests spawn `nats-server` if present and skip otherwise; CI installs it.

type Proc = ReturnType<typeof Bun.spawn>;

const serverBin = Bun.which("nats-server");
const hasServer = serverBin !== null;
const sdk = join(import.meta.dir, "index.ts");
const app = "ae";

let server: Proc | undefined;
let storeDir = "";
let nc: NatsConnection | undefined;
let url = "";
const thralls: Proc[] = [];

beforeAll(async () => {
  if (!hasServer) return;
  const port = 22000 + Math.floor(Math.random() * 1000);
  storeDir = mkdtempSync(join(tmpdir(), "aether-initctx-"));
  server = Bun.spawn([serverBin!, "-js", "-a", "127.0.0.1", "-p", String(port), "-sd", storeDir], { stdout: "ignore", stderr: "ignore" });
  url = `nats://127.0.0.1:${port}`;
  for (let i = 0; i < 50 && !nc; i++) {
    try {
      nc = await connect({ servers: url });
    } catch {
      await Bun.sleep(100);
    }
  }
  if (!nc) throw new Error("nats-server did not start");
  // The sink is a durable thrall that does not run: its mailbox takes confirmed casts.
  const jsm = await nc.jetstreamManager();
  await jsm.streams.add({
    name: subjects.stream(app, "sink"),
    subjects: [subjects.cast(app, "sink")],
    retention: RetentionPolicy.Workqueue,
    storage: StorageType.Memory,
  });
});

afterAll(async () => {
  for (const p of thralls) p.kill();
  if (nc) await nc.close();
  server?.kill();
  if (storeDir) rmSync(storeDir, { recursive: true, force: true });
});

// The keeper keeps the Ctx from its init and that of every "work" message it handles, and reports and
// uses them when asked on keeper.<name>, a subject outside its mailbox. A message with hold set is
// handled until a message comes on release.<name>. It runs as a process of its own, as a thrall does.
const keeperThrall = `import { start, startFSM, startEvent } from ${JSON.stringify(sdk)};
const name = process.env.AETHER_NAME;
const kept = [];
let released;
const release = new Promise((resolve) => (released = resolve));

const init = (ctx) => {
  ctx.log = { ...ctx.log, site: "north" };
  kept.push(ctx);
  ctx.nats.subscribe("release." + name, { callback: () => released() });
  ctx.nats.subscribe("keeper." + name, { callback: async (_err, msg) => {
    const { of, send } = msg.json();
    const ctx = kept[of];
    if (!ctx) return msg.respond(JSON.stringify(null));
    const report = { trace: ctx.trace, msgId: ctx.msgId, site: ctx.log.site };
    const started = Date.now();
    try {
      if (send === "cast") ctx.cast("sink", "note");
      if (send === "castConfirmed") await ctx.castConfirmed("sink", "note");
      if (send === "call") await ctx.call("oracle", "ask");
      if (send === "wait") await ctx.call("ghost", "anything", {}, { waitForTargetMs: 1000 });
    } catch (err) {
      report.code = String(err?.code ?? err);
    }
    msg.respond(JSON.stringify({ ...report, tookMs: Date.now() - started }));
  } });
  return 0;
};
const work = async (payload, ctx) => {
  kept.push(ctx);
  if (payload?.hold) await release;
};

const kinds = {
  GenServer: () => start({
    name, init,
    handleCall: { work: async (p, s, ctx) => (await work(p, ctx), [null, s]) },
    handleCast: { work: async (p, s, ctx) => (await work(p, ctx), s) },
  }),
  FSM: () => startFSM({
    name, init, initial: "on",
    states: { on: { on: { work: { fn: async (ev, data, ctx) => (await work(ev.payload, ctx), { data }) } } } },
  }),
  gen_event: () => startEvent({
    name,
    handlers: { keeper: { init, handleEvent: async (ev, s, ctx) => (await work(ev.payload, ctx), s) } },
  }),
};
await kinds[process.env.KEEPER_KIND]();`;

// Report is what the keeper says about one of its Ctx objects, and how the send through it went.
interface Report {
  trace: string;
  msgId: string;
  site?: string;
  code?: string;
  tookMs: number;
}

class Keeper {
  private constructor(
    private readonly name: string,
    private readonly verb: "call" | "cast",
  ) {}

  static async start(kind: string, verb: "call" | "cast", name: string): Promise<Keeper> {
    thralls.push(
      Bun.spawn(["bun", "--eval", keeperThrall], {
        env: {
          ...(process.env as Record<string, string>),
          AETHER_NATS_URL: url,
          AETHER_APP: app,
          AETHER_NAME: name,
          AETHER_LOG_LEVEL: "error",
          KEEPER_KIND: kind,
        },
        stdout: "ignore",
        stderr: "inherit",
      }),
    );
    // Up once its call subject answers, be it with an error: an event manager takes no calls.
    await new Client(nc!, app).call(name, "_ready_probe", {}, { waitForTargetMs: 10_000 }).catch(() => undefined);
    return new Keeper(name, verb);
  }

  // work sends one message to handle; a call is given timeoutMs to be answered.
  async work(trace: string, opts: { hold?: boolean; timeoutMs?: number } = {}): Promise<void> {
    const client = new Client(nc!, app);
    const payload = { hold: opts.hold ?? false };
    if (this.verb === "call") await client.call(this.name, "work", payload, { trace, timeoutMs: opts.timeoutMs ?? 2000 });
    else client.cast(this.name, "work", payload, { trace });
  }

  // ctx reports on the Ctx from init (0) or on that of the n-th message, once it is being handled, and
  // sends through it when told how.
  async ctx(of: number, send?: string): Promise<Report> {
    for (let i = 0; i < 100; i++) {
      const report = await this.ask(of);
      if (report) return send ? (await this.ask(of, send))! : report;
      await Bun.sleep(20);
    }
    throw new Error(`${this.name} did not get to message ${of}`);
  }

  private async ask(of: number, send?: string): Promise<Report | null> {
    return (await nc!.request(`keeper.${this.name}`, JSON.stringify({ of, send }), { timeout: 5000 })).json<Report | null>();
  }

  release(): void {
    nc!.publish(`release.${this.name}`);
  }
}

// inbox records the envelopes that reach subject; next resolves with the next one.
function inbox(subject: string, reply = false): { next: () => Promise<Envelope>; sub: Subscription } {
  const sub = nc!.subscribe(subject);
  const messages = sub[Symbol.asyncIterator]();
  return {
    sub,
    next: async () => {
      const { value: msg } = await messages.next();
      const e = decode(msg.data) as Envelope;
      if (reply) msg.respond(encode(okReply(e, null)));
      return e;
    },
  };
}

const keepers = [
  { label: "GenServer call", kind: "GenServer", verb: "call" },
  { label: "GenServer cast", kind: "GenServer", verb: "cast" },
  { label: "FSM", kind: "FSM", verb: "call" },
  { label: "gen_event", kind: "gen_event", verb: "cast" },
] as const;

describe.each([...keepers])("$label", ({ label, kind, verb }) => {
  const named = (what: string) => `${label.toLowerCase().replace(" ", "-")}-${what}`;

  // Only calls have a deadline.
  if (verb === "call") test("the Ctx from init waits for a target in full after a call long past its deadline", async () => {
    if (!hasServer) return;
    const keeper = await Keeper.start(kind, verb, named("waits"));
    await keeper.work("t-work", { timeoutMs: 300 });
    await keeper.ctx(1); // handled
    await Bun.sleep(300); // its deadline is over for certain

    const report = await keeper.ctx(0, "wait");
    expect(report.code).toBe(ErrorCode.NoResponders);
    expect(report.tookMs).toBeGreaterThanOrEqual(990); // a timer may fire a moment early
  }, 20_000);

  test("the Ctx from init carries nothing of the message being handled", async () => {
    if (!hasServer) return;
    const keeper = await Keeper.start(kind, verb, named("free"));
    const casts = inbox(subjects.cast(app, "sink"));
    const handled = keeper.work("t-work", { hold: true });
    await keeper.ctx(1); // the handler is running

    const traces: (string | undefined)[] = [];
    try {
      for (let i = 0; i < 2; i++) {
        const report = await keeper.ctx(0, "cast");
        expect(report).toMatchObject({ trace: "", msgId: "" });
        traces.push((await casts.next()).trace);
      }
    } finally {
      keeper.release();
      await handled; // not left to time out in another test
      casts.sub.unsubscribe();
    }
    expect(traces[0]).toBeTruthy();
    expect(traces).not.toContain("t-work");
    expect(traces[0]).not.toBe(traces[1]);
  }, 20_000);

  test("a handler's Ctx stays with its message, and everything sent through it carries its trace", async () => {
    if (!hasServer) return;
    const keeper = await Keeper.start(kind, verb, named("stays"));
    await keeper.work("t-first");
    const first = await keeper.ctx(1);
    await keeper.work("t-second");
    expect((await keeper.ctx(2)).trace).toBe("t-second");

    const casts = inbox(subjects.cast(app, "sink"));
    const calls = inbox(subjects.call(app, "oracle"), true);
    for (const [send, received] of [["cast", casts], ["castConfirmed", casts], ["call", calls]] as const) {
      const [e, report] = await Promise.all([received.next(), keeper.ctx(1, send)]);
      expect(report.code).toBeUndefined();
      expect(report).toMatchObject({ trace: "t-first", msgId: first.msgId });
      expect(e.trace).toBe("t-first");
    }
    casts.sub.unsubscribe();
    calls.sub.unsubscribe();
  }, 20_000);

  test("handlers get what init left in its Ctx", async () => {
    if (!hasServer) return;
    const keeper = await Keeper.start(kind, verb, named("log"));
    await keeper.work("t-work");
    expect((await keeper.ctx(1)).site).toBe("north");
  }, 20_000);
});

const quiet = newLogger({ component: "test" }, { level: "error", format: "json", write: () => {} });

test("a sender that init replaced is what handlers get, and the others still carry the message's trace", async () => {
  const base = newCtx({} as NatsConnection, app, "wrapper", quiet);
  const { call, castConfirmed } = base;
  const counted: string[] = [];
  base.cast = (target) => void counted.push(target);
  const ctx = messageCtx(base, { trace: "t-work" });

  ctx.cast("sink", "note");
  expect(counted).toEqual(["sink"]);
  expect(ctx.call).not.toBe(call);
  expect(ctx.castConfirmed).not.toBe(castConfirmed);
});

// Doubles as users write them: an event bus has to leave what makes them work alone.
class CtxDouble {
  trace = "";
  msgId = "";
  readonly sent: string[] = [];
  cast(target: string): void {
    this.sent.push(`${target} ${this.trace}`);
  }
}

function literalDouble() {
  const sent: string[] = [];
  const double = { trace: "", msgId: "", sent, cast: (target: string) => void sent.push(`${target} ${double.trace}`) };
  return double;
}

test.each([
  ["an instance of a class", () => new CtxDouble()],
  ["a literal that reads its own trace", literalDouble],
])("an event bus works with a Ctx double that is %s", async (_kind, make) => {
  const double = make();
  const bus = createEventBus(
    { name: "bus", handlers: { noter: { handleEvent: (_ev, _s, ctx) => ctx.cast("sink", "note") } } },
    double as unknown as Ctx,
    {},
    quiet,
  );
  await bus.send({ op: "note", payload: {} }, "t-first");
  await bus.send({ op: "note", payload: {} }, "t-second");
  expect(double.sent).toEqual(["sink t-first", "sink t-second"]);
});
