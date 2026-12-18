import { test, expect, afterAll } from "bun:test";
import { unknownCaller } from "./identity";
import { connect, type NatsConnection } from "nats";
import { Mailbox, mailboxLimitsFromEnv, mailboxReceiver, positiveInt, subscribeMailbox, type MailboxLimits, type MailboxMsg, type MailboxRoutes, type Slot } from "./mailbox";
import { createMachine, type FSMDef } from "./fsm";
import { createEventBus } from "./event";
import { newLogger, type Logger } from "./log";
import type { Ctx } from "./thrall";
import { decode, encode, DEFAULT_MAILBOX_MAX, DEFAULT_MAILBOX_MAX_BYTES, type Envelope } from "./envelope";

// Unit tests of the bounded mailbox: admission, what a message turned away gets, the depth it
// reports, the episode logs, and that the FSM and the event manager sit behind the same bound. No
// bus, except in the memory test at the end: messages are handed to the receiver by hand, and every
// handler is a promise the test settles when it wants.

const quiet: Logger = { debug() {}, info() {}, warn() {}, error() {}, with: () => quiet };

function capturingLogger() {
  const lines: Array<{ level: string; msg: string }> = [];
  const log = newLogger({}, { level: "debug", format: "json", write: (l) => lines.push(JSON.parse(l)) });
  return { lines, log };
}

// gate is a promise the test opens when it wants: a handler that awaits it holds the mailbox.
function gate() {
  let open!: () => void;
  const opened = new Promise<void>((resolve) => (open = resolve));
  return { opened, open };
}

// Sent collects what the receiver answered on the bus.
interface Wire {
  replies: Envelope[];
  call(id: string, data?: Uint8Array): MailboxMsg;
  cast(op: string, data?: Uint8Array): MailboxMsg;
}

function wire(app = "ae", name = "box"): Wire {
  const replies: Envelope[] = [];
  const respond = (data?: Uint8Array | string) => {
    replies.push(decode(data as Uint8Array));
    return true;
  };
  return {
    replies,
    call: (id, data = encode({ v: 1, id, kind: "call", op: "work", payload: {} })) => ({ subject: `aether.${app}.${name}.call`, reply: `_INBOX.${id}`, data, respond }),
    cast: (op, data = encode({ v: 1, kind: "cast", op, payload: {} })) => ({ subject: `aether.${app}.${name}.cast`, reply: "", data, respond }),
  };
}

// serialRoutes are the GenServer's routes in miniature: each admitted message runs on the
// mailbox's serialized queue, waits for hold, and ends with finish. Like a real handler it keeps
// its envelope until it has run, so a held message holds its payload in memory.
function serialRoutes(mailbox: Mailbox, hold: Promise<void>, handled: string[]): MailboxRoutes {
  const run = (e: Envelope, slot: Slot) =>
    void mailbox.enqueue(async () => {
      mailbox.started();
      try {
        await hold;
        handled.push(`${e.kind}:${e.kind === "call" ? e.id : e.op}`);
      } finally {
        mailbox.finish(slot);
      }
    });
  return {
    call: (e, _respond, slot) => run(e, slot),
    cast: (e, slot) => run(e, slot),
  };
}

const limits = (max: number, maxBytes = DEFAULT_MAILBOX_MAX_BYTES): MailboxLimits => ({ max, maxBytes });

test("the limits come from the environment, and a value that is not a positive integer is ignored", () => {
  expect(mailboxLimitsFromEnv({})).toEqual({ max: DEFAULT_MAILBOX_MAX, maxBytes: DEFAULT_MAILBOX_MAX_BYTES });
  expect(mailboxLimitsFromEnv({ AETHER_MAILBOX_MAX: "50", AETHER_MAILBOX_MAX_BYTES: "1048576" })).toEqual({ max: 50, maxBytes: 1048576 });
  // Past int64 is no number Go or Python accepts either.
  for (const bad of ["", "0", "00", "-5", "+5", " 5", "5 ", "abc", "1.5", "1e3", "12abc", "\u0665", "9223372036854775808", "99999999999999999999"]) {
    expect(mailboxLimitsFromEnv({ AETHER_MAILBOX_MAX: bad, AETHER_MAILBOX_MAX_BYTES: bad })).toEqual({
      max: DEFAULT_MAILBOX_MAX,
      maxBytes: DEFAULT_MAILBOX_MAX_BYTES,
    });
  }
});

test("a limit Go and Python accept but a JS number cannot hold exactly means no limit, not the default", () => {
  const safe = Number.MAX_SAFE_INTEGER;
  expect(positiveInt(String(safe))).toBe(safe);
  for (const huge of [String(BigInt(safe) + 1n), "9007199254740993", "9223372036854775807", "0009223372036854775807"]) {
    expect(positiveInt(huge)).toBe(safe);
    expect(mailboxLimitsFromEnv({ AETHER_MAILBOX_MAX: huge, AETHER_MAILBOX_MAX_BYTES: huge })).toEqual({ max: safe, maxBytes: safe });
  }
  expect(positiveInt("007")).toBe(7);
});

test("a call into a full mailbox is answered overloaded at once and never reaches its handler", async () => {
  const mailbox = new Mailbox(limits(2), quiet);
  const hold = gate();
  const handled: string[] = [];
  const receive = mailboxReceiver(mailbox, serialRoutes(mailbox, hold.opened, handled), quiet);
  const bus = wire();

  receive(bus.call("c-1"));
  receive(bus.call("c-2"));
  expect(bus.replies).toEqual([]);

  receive(bus.call("c-3"));
  expect(bus.replies).toEqual([
    {
      v: 1,
      id: "c-3",
      kind: "reply",
      status: "error",
      error: {
        type: "overloaded",
        message: `mailbox full (at most 2 messages or ${DEFAULT_MAILBOX_MAX_BYTES} bytes), call refused before it could be handled`,
        retryable: true,
      },
    },
  ]);
  expect(mailbox.snapshot()).toMatchObject({ mailbox_depth: 2, overloaded_total: 1, mailbox_max: 2 });
  expect(mailbox.snapshot().dropped_total).toBeUndefined();

  hold.open();
  await mailbox.idle();
  expect(handled).toEqual(["call:c-1", "call:c-2"]); // the refused call never ran
  expect(mailbox.snapshot()).toMatchObject({ mailbox_depth: 0, processed_total: 2, overloaded_total: 1 });
});

test("casts into a full mailbox are dropped and counted: handled + dropped == sent", async () => {
  const mailbox = new Mailbox(limits(5), quiet);
  const hold = gate();
  const handled: string[] = [];
  const receive = mailboxReceiver(mailbox, serialRoutes(mailbox, hold.opened, handled), quiet);
  const bus = wire();

  const sent = 40;
  for (let i = 0; i < sent / 2; i++) receive(bus.cast(`t${i}`));
  hold.open(); // the queue drains while the rest arrive
  for (let i = sent / 2; i < sent; i++) {
    receive(bus.cast(`t${i}`));
    if (i % 4 === 0) await Bun.sleep(0); // let the queue make progress between bursts
  }
  await mailbox.idle();

  const dropped = mailbox.snapshot().dropped_total ?? 0;
  expect(dropped).toBeGreaterThan(0);
  expect(handled.length).toBeGreaterThan(5);
  expect(handled.length + dropped).toBe(sent);
  expect(bus.replies).toEqual([]); // nobody waits for a cast
  expect(mailbox.snapshot().overloaded_total).toBeUndefined();
});

test("a cast turned away is not even decoded, and a call without a reply subject is dropped", () => {
  const { lines, log } = capturingLogger();
  const mailbox = new Mailbox(limits(1), log);
  const hold = gate();
  const receive = mailboxReceiver(mailbox, serialRoutes(mailbox, hold.opened, []), log);
  const bus = wire();

  receive(bus.cast("first"));
  receive(bus.cast("garbage", new TextEncoder().encode("not json at all")));
  receive({ ...bus.call("no-reply"), reply: "" });
  expect(lines.filter((l) => l.msg.includes("not an envelope"))).toEqual([]);
  expect(bus.replies).toEqual([]);
  expect(mailbox.snapshot()).toMatchObject({ mailbox_depth: 1, dropped_total: 2 });
  hold.open();
});

test("an admitted message that is not an envelope gives its place back", () => {
  const { lines, log } = capturingLogger();
  const mailbox = new Mailbox(limits(10), log);
  const handled: string[] = [];
  const receive = mailboxReceiver(mailbox, serialRoutes(mailbox, Promise.resolve(), handled), log);

  receive(wire().cast("x", new TextEncoder().encode("{oops")));
  expect(lines.map((l) => [l.level, l.msg])).toEqual([["WARN", "ignoring a message that is not an envelope"]]);
  expect(mailbox.snapshot()).toMatchObject({ mailbox_depth: 0, processed_total: 0 });
  expect(handled).toEqual([]);
});

test("messages other than call and cast do not go through the mailbox", () => {
  const mailbox = new Mailbox(limits(1), quiet);
  const receive = mailboxReceiver(mailbox, serialRoutes(mailbox, gate().opened, []), quiet);
  receive({ ...wire().cast("x"), subject: "aether.ae.box.info" });
  expect(mailbox.snapshot()).toMatchObject({ mailbox_depth: 0 });
  expect(mailbox.snapshot().dropped_total).toBeUndefined();
});

test("the byte limit turns a message away even while the count allows it", () => {
  const mailbox = new Mailbox(limits(100, 100), quiet);
  expect(mailbox.admit(40)).toBeDefined();
  expect(mailbox.admit(40)).toBeDefined();
  expect(mailbox.admit(40)).toBeUndefined(); // 120 > 100
  expect(mailbox.admit(20)).toBeDefined(); // exactly 100 fits
  expect(mailbox.admit(1)).toBeUndefined();
  expect(mailbox.snapshot().mailbox_depth).toBe(3);
});

test("an empty mailbox admits a message larger than the byte limit, and only that one", () => {
  const mailbox = new Mailbox(limits(100, 10), quiet);
  const big = mailbox.admit(1000);
  expect(big).toBeDefined();
  expect(mailbox.admit(1)).toBeUndefined();
  mailbox.release(big!);
  expect(mailbox.admit(1000)).toBeDefined();
});

test("the depth is every admitted message not yet finished: a held handler plus N waiting is N+1", async () => {
  const mailbox = new Mailbox(limits(100), quiet);
  const hold = gate();
  const receive = mailboxReceiver(mailbox, serialRoutes(mailbox, hold.opened, []), quiet);
  const bus = wire();
  const waiting = 7;
  receive(bus.call("held"));
  await Bun.sleep(0); // the first message's turn comes; it waits for hold
  for (let i = 0; i < waiting; i++) receive(bus.cast(`t${i}`));

  expect(mailbox.snapshot()).toMatchObject({ mailbox_depth: waiting + 1, in_flight: 1 });
  hold.open();
  await mailbox.idle();
  expect(mailbox.snapshot()).toMatchObject({ mailbox_depth: 0, processed_total: waiting + 1 });
  expect(mailbox.snapshot().in_flight).toBeUndefined();
});

test("a full mailbox logs one warning when it starts turning messages away and one line when it recovers", async () => {
  const { lines, log } = capturingLogger();
  const mailbox = new Mailbox(limits(4, 1000), log);
  const slots = [mailbox.admit(100)!, mailbox.admit(100)!, mailbox.admit(100)!, mailbox.admit(100)!];

  expect(mailbox.admit(100)).toBeUndefined();
  mailbox.refuse();
  expect(mailbox.admit(100)).toBeUndefined();
  mailbox.drop();
  mailbox.drop();
  mailbox.refuse();
  expect(lines).toHaveLength(1);
  expect(lines[0]).toMatchObject({ level: "WARN", msg: "mailbox full (4 messages, 400 bytes; limit 4 messages, 1000 bytes): refusing calls and dropping casts" });

  mailbox.started();
  mailbox.finish(slots[0]!); // 3 left: above half the limit, still full
  expect(lines).toHaveLength(1);
  mailbox.expire(slots[1]!); // 2 left = 4 / 2: recovered
  expect(lines).toHaveLength(2);
  expect(lines[1]).toMatchObject({ level: "INFO", msg: "mailbox recovered: refused 2 calls and dropped 2 casts while full" });

  mailbox.release(slots[2]!); // nothing more to say
  expect(lines).toHaveLength(2);

  // A new episode warns again and counts from zero.
  const refill = [mailbox.admit(100)!, mailbox.admit(100)!, mailbox.admit(100)!];
  mailbox.drop();
  expect(lines).toHaveLength(3);
  expect(lines[2]).toMatchObject({ level: "WARN", msg: "mailbox full (4 messages, 400 bytes; limit 4 messages, 1000 bytes): refusing calls and dropping casts" });
  for (const slot of [...refill, slots[3]!]) mailbox.release(slot);
  expect(lines[3]).toMatchObject({ level: "INFO", msg: "mailbox recovered: refused 0 calls and dropped 1 casts while full" });
  expect(lines).toHaveLength(4);
  expect(mailbox.snapshot()).toMatchObject({ mailbox_depth: 0, overloaded_total: 2, dropped_total: 3 });
});

test("an episode the byte limit opened lasts until the bytes are down to half too: one warning, one recovery", () => {
  const { lines, log } = capturingLogger();
  // A count limit far away and room for three messages of 300 bytes: the byte limit alone turns
  // messages away, while the count stays below half of its limit throughout.
  const mailbox = new Mailbox(limits(100, 1000), log);
  const held = [mailbox.admit(300)!, mailbox.admit(300)!, mailbox.admit(300)!];
  for (let round = 0; round < 20; round++) {
    expect(mailbox.admit(300)).toBeUndefined(); // 1200 > 1000
    mailbox.drop();
    mailbox.release(held.shift()!); // handled: 600 bytes left, above half the byte limit
    held.push(mailbox.admit(300)!); // the next one is admitted: 900 bytes
  }
  expect(lines.map((l) => l.msg)).toEqual([
    "mailbox full (3 messages, 900 bytes; limit 100 messages, 1000 bytes): refusing calls and dropping casts",
  ]);

  mailbox.release(held.shift()!); // 600 bytes: still above half
  expect(lines).toHaveLength(1);
  mailbox.release(held.shift()!); // 300 bytes: below half of both limits
  expect(lines.map((l) => l.msg)).toEqual([
    "mailbox full (3 messages, 900 bytes; limit 100 messages, 1000 bytes): refusing calls and dropping casts",
    "mailbox recovered: refused 0 calls and dropped 20 casts while full",
  ]);
  mailbox.release(held.shift()!);
  expect(lines).toHaveLength(2);
});

test("a mailbox of one recovers once it is empty", () => {
  const { lines, log } = capturingLogger();
  const mailbox = new Mailbox(limits(1), log);
  const slot = mailbox.admit(5)!;
  expect(mailbox.admit(5)).toBeUndefined();
  mailbox.drop();
  mailbox.release(slot);
  expect(lines.map((l) => l.msg)).toEqual([
    `mailbox full (1 messages, 5 bytes; limit 1 messages, ${DEFAULT_MAILBOX_MAX_BYTES} bytes): refusing calls and dropping casts`,
    "mailbox recovered: refused 0 calls and dropped 1 casts while full",
  ]);
});

test("idle waits for everything admitted, including what was admitted while it waited", async () => {
  const mailbox = new Mailbox(limits(10), quiet);
  const hold = gate();
  const handled: string[] = [];
  const receive = mailboxReceiver(mailbox, serialRoutes(mailbox, hold.opened, handled), quiet);
  const bus = wire();
  receive(bus.cast("a"));
  receive(bus.cast("b"));

  let idle = false;
  const drained = mailbox.idle().then(() => (idle = true));
  await Bun.sleep(0);
  expect(idle).toBe(false);
  hold.open();
  await drained;
  expect(handled).toEqual(["cast:a", "cast:b"]);
  expect(mailbox.snapshot()).toMatchObject({ mailbox_depth: 0, processed_total: 2 });
});

test("a job that fails does not stop the queue", async () => {
  const mailbox = new Mailbox(limits(10), quiet);
  const ran: string[] = [];
  const failed = mailbox.enqueue(async () => {
    throw new Error("boom");
  });
  const next = mailbox.enqueue(async () => {
    ran.push("next");
  });
  await expect(failed).rejects.toThrow("boom");
  await next;
  await mailbox.idle();
  expect(ran).toEqual(["next"]);
});

test("room counts the places the count limit has left; whenReleased waits for the next release", async () => {
  const mailbox = new Mailbox(limits(2), quiet);
  expect(mailbox.room(0)).toBe(2);
  const a = mailbox.occupy(0);
  const b = mailbox.occupy(0);
  const c = mailbox.occupy(0); // occupy ignores the limit: the mailbox may run over it
  expect(mailbox.room(0)).toBe(0);

  let released = 0;
  const waiting = mailbox.whenReleased().then(() => released++);
  await Bun.sleep(0);
  expect(released).toBe(0); // nothing has changed: no wake-up
  mailbox.release(a);
  await waiting;
  expect(released).toBe(1);
  expect(mailbox.room(0)).toBe(0); // 2 of 2: still no room
  mailbox.release(b);
  expect(mailbox.room(0)).toBe(1);
  mailbox.release(c);
  expect(mailbox.room(0)).toBe(2);
});

test("room takes no more casts of the last batch's largest size than fit in the bytes left", () => {
  const mailbox = new Mailbox(limits(100, 1000), quiet);
  expect(mailbox.room(0)).toBe(100); // the sizes are not known yet: the count alone
  expect(mailbox.room(300)).toBe(3);
  const held = mailbox.occupy(300);
  expect(mailbox.room(300)).toBe(2); // 700 bytes left
  expect(mailbox.room(1)).toBe(99); // the count still caps it
  const over = mailbox.occupy(900); // a cast taken whatever the room: 1200 bytes
  expect(mailbox.room(300)).toBe(0); // past the limit: none, not a negative number
  mailbox.release(held);
  mailbox.release(over);
  expect(mailbox.room(5000)).toBe(1); // empty: one, however large, as admit lets one in
});

test("a closed mailbox has no room and wakes whoever waits for a release", async () => {
  const mailbox = new Mailbox(limits(1), quiet);
  const held = mailbox.occupy(0);
  let closed = false;
  const closing = mailbox.whenClosed().then(() => (closed = true));
  const waiting = mailbox.whenReleased();

  mailbox.close();
  await waiting; // the durable reader waiting for room is not left behind by a drain
  await closing;
  expect(closed).toBe(true);
  expect(mailbox.closed).toBe(true);
  mailbox.release(held);
  expect(mailbox.room(0)).toBe(0); // empty, but nothing more is to be taken
  await mailbox.whenReleased(); // resolves at once: the reader sees closed and stops
  mailbox.close(); // idempotent
  expect(mailbox.snapshot().mailbox_depth).toBe(0);
});

// A minimal ctx: the FSM and event handlers below do not touch NATS.
function testCtx(): Ctx {
  return {
    nats: {} as unknown as Ctx["nats"],
    name: "box",
    app: "ae",
    log: quiet,
    trace: "",
    msgId: "",
    caller: unknownCaller,
    singletonEpoch: 0,
    call: (() => Promise.resolve(undefined)) as Ctx["call"],
    cast: () => {},
    castConfirmed: async () => {},
    append: async () => {},
    startChild: async () => "",
    stopChild: async () => {},
  };
}

test("an FSM sits behind the same bound: a held reaction fills it and the next call is overloaded", async () => {
  const mailbox = new Mailbox(limits(2), quiet);
  const hold = gate();
  const def: FSMDef<number> = {
    name: "box",
    initial: "idle",
    init: () => 0,
    states: {
      idle: {
        on: {
          work: {
            fn: async (_e, n) => {
              await hold.opened;
              return { data: n + 1, reply: n + 1 };
            },
          },
        },
      },
    },
  };
  const machine = createMachine(def, testCtx(), 0, quiet, mailbox);
  const receive = mailboxReceiver(
    mailbox,
    {
      call: (e, respond, slot) => void machine.send({ op: e.op ?? "", payload: e.payload, kind: "call" }, e, (r) => respond(encode(r)), slot),
      cast: (e, slot) => void machine.send({ op: e.op ?? "", payload: e.payload, kind: "cast" }, e, undefined, slot),
    },
    quiet,
  );
  const bus = wire();

  receive(bus.call("c-1"));
  receive(bus.cast("work"));
  receive(bus.call("c-2"));
  receive(bus.cast("work"));
  expect(bus.replies.map((r) => [r.id, r.error?.type])).toEqual([["c-2", "overloaded"]]);
  expect(machine.snapshot()).toMatchObject({ mailbox_depth: 2, overloaded_total: 1, dropped_total: 1, mailbox_max: 2 });

  hold.open();
  await machine.drain();
  expect(machine.data()).toBe(2);
  expect(bus.replies.map((r) => [r.id, r.status])).toEqual([
    ["c-2", "error"],
    ["c-1", "ok"],
  ]);
  expect(machine.snapshot()).toMatchObject({ mailbox_depth: 0, processed_total: 2 });
  machine.stop();
});

test("an FSM state timeout is never turned away by a full mailbox", async () => {
  const mailbox = new Mailbox(limits(1), quiet);
  const fired = gate();
  const def: FSMDef<number> = {
    name: "box",
    initial: "armed",
    init: () => 0,
    states: {
      armed: {
        timeout: { after: 1, op: "expire" },
        on: {
          expire: {
            fn: (_e, n) => {
              fired.open();
              return { next: "done", data: n };
            },
          },
        },
      },
      done: { on: {} },
    },
  };
  const filler = mailbox.occupy(0); // the mailbox is full before the timeout fires
  const machine = createMachine(def, testCtx(), 0, quiet, mailbox);
  await fired.opened;
  await machine.drain();
  expect(machine.state()).toBe("done");
  mailbox.release(filler);
  expect(machine.snapshot()).toMatchObject({ mailbox_depth: 0, processed_total: 1 });
  expect(machine.snapshot().dropped_total).toBeUndefined();
  machine.stop();
});

test("an event manager sits behind the same bound: casts beyond it are dropped", async () => {
  const mailbox = new Mailbox(limits(3), quiet);
  const hold = gate();
  const seen: string[] = [];
  const bus = createEventBus(
    {
      name: "box",
      handlers: {
        record: {
          handleEvent: async (ev, s) => {
            await hold.opened;
            seen.push(ev.op);
            return s;
          },
        },
      },
    },
    testCtx(),
    {},
    quiet,
    mailbox,
  );
  const receive = mailboxReceiver(
    mailbox,
    {
      call: () => {
        throw new Error("no calls in this test");
      },
      cast: (e, slot) => void bus.send({ op: e.op ?? "", payload: e.payload }, e.trace, slot),
    },
    quiet,
  );
  const sent = 10;
  for (let i = 0; i < sent; i++) receive(wire().cast(`e${i}`));
  expect(bus.snapshot()).toMatchObject({ mailbox_depth: 3, dropped_total: 7, mailbox_max: 3 });

  hold.open();
  await bus.drain();
  expect(seen).toEqual(["e0", "e1", "e2"]);
  expect(seen.length + (bus.snapshot().dropped_total ?? 0)).toBe(sent);
});

// The memory test: a real flood over a real bus into a mailbox whose handler is held, so every
// message beyond the bound must be turned away rather than kept. Without the bound the process
// would hold the whole flood (100 MiB). It runs in this process: the publisher reuses one encoded
// message and flushes every MiB, so the only memory that can grow with the flood is the mailbox's.
const serverBin = Bun.which("nats-server");
let server: ReturnType<typeof Bun.spawn> | undefined;
const connections: NatsConnection[] = [];

afterAll(async () => {
  for (const nc of connections) await nc.close();
  server?.kill();
});

async function startServer(): Promise<string> {
  const port = 19000 + Math.floor(Math.random() * 1000);
  server = Bun.spawn([serverBin!, "-a", "127.0.0.1", "-p", String(port)], { stdout: "ignore", stderr: "ignore" });
  const url = `nats://127.0.0.1:${port}`;
  for (let i = 0; i < 50; i++) {
    try {
      connections.push(await connect({ servers: url }));
      return url;
    } catch {
      await Bun.sleep(100);
    }
  }
  throw new Error("nats-server did not start");
}

test("a flood far beyond the bound does not grow the process beyond the bound", async () => {
  if (!serverBin) return;
  const url = await startServer();
  const consumer = connections[0]!;
  const producer = await connect({ servers: url });
  connections.push(producer);

  const MiB = 1024 * 1024;
  const bound = { max: 50, maxBytes: 1 * MiB };
  const mailbox = new Mailbox(bound, quiet);
  const hold = gate();
  const handled: string[] = [];
  const subject = "aether.ae.flood.cast";
  const sub = subscribeMailbox(consumer, subject, mailbox, serialRoutes(mailbox, hold.opened, handled), quiet);
  await consumer.flush();

  const message = encode({ v: 1, kind: "cast", op: "fill", payload: "x".repeat(64 * 1024) });
  const perMiB = Math.ceil(MiB / message.length);
  const sent = Math.ceil((100 * MiB) / message.length) + perMiB;

  Bun.gc(true);
  const before = process.memoryUsage().rss;
  for (let i = 0; i < sent; i++) {
    producer.publish(subject, message);
    if (i % perMiB === 0) await producer.flush();
  }
  await producer.flush(); // the server has routed every message to the consumer ...
  await consumer.flush(); // ... and the consumer has read past all of them
  Bun.gc(true);
  const grown = process.memoryUsage().rss - before;

  const m = mailbox.snapshot();
  expect(m.mailbox_depth).toBeLessThanOrEqual(bound.max);
  expect(m.mailbox_depth + (m.dropped_total ?? 0)).toBe(sent); // everything arrived: held or dropped
  console.log(`flood ${((sent * message.length) / MiB).toFixed(0)} MiB, held ${m.mailbox_depth}, dropped ${m.dropped_total}, rss grew ${(grown / MiB).toFixed(1)} MiB`);
  expect(grown).toBeLessThan(bound.maxBytes + 32 * MiB);

  hold.open();
  await mailbox.idle();
  sub.unsubscribe();
  expect(handled.length + (m.dropped_total ?? 0)).toBe(sent);
}, 60000);
