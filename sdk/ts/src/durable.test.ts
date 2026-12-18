import { test, expect, beforeAll, afterAll } from "bun:test";
import {
  AckPolicy,
  connect,
  DeliverPolicy,
  nanos,
  RetentionPolicy,
  StorageType,
  type ConsumerInfo,
  type DeliveryInfo,
  type JsMsg,
  type NatsConnection,
} from "nats";
import { subjects } from "./subjects";
import { decode, encode, DEFAULT_MAX_DELIVER, type Envelope } from "./envelope";
import { consumeDurableCast, type DurableCastHandler } from "./durable";
import { maxDeliverFromEnv, openDeliveryLedger } from "./deliveries";
import { Mailbox, type MailboxLimits } from "./mailbox";
import type { Fields, Logger } from "./log";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

type Proc = ReturnType<typeof Bun.spawn>;

// These tests need a real JetStream server; they spawn `nats-server` if present and skip
// otherwise (so CI without the binary stays green).
const serverBin = Bun.which("nats-server");
const hasServer = serverBin !== null;

let proc: Proc | undefined;
let nc: NatsConnection | undefined;
let url = "";
let storeDir = "";
const app = "dur";

const quiet: Logger = { debug() {}, info() {}, warn() {}, error() {}, with: () => quiet };
const roomy: MailboxLimits = { max: 10_000, maxBytes: 64 << 20 };

// startServer runs nats-server with a JetStream store of its own, so no run sees the streams of an
// earlier one that happened to draw the same port.
async function startServer(): Promise<{ proc: Proc; url: string }> {
  const port = 16000 + Math.floor(Math.random() * 1000);
  storeDir = mkdtempSync(join(tmpdir(), "aether-js-dur-"));
  const p = Bun.spawn([serverBin!, "-js", "-a", "127.0.0.1", "-p", String(port), "-sd", storeDir], {
    stdout: "ignore",
    stderr: "ignore",
  });
  const u = `nats://127.0.0.1:${port}`;
  for (let i = 0; i < 50; i++) {
    try {
      const c = await connect({ servers: u });
      await c.close();
      return { proc: p, url: u };
    } catch {
      await Bun.sleep(100);
    }
  }
  throw new Error("nats-server did not start");
}

// provisionCast creates the durable cast stream for `name` as the lord does: a WorkQueue, from which
// an acknowledged or terminated cast is removed.
async function provisionCast(name: string): Promise<void> {
  const jsm = await nc!.jetstreamManager();
  await jsm.streams.add({
    name: subjects.stream(app, name),
    subjects: [subjects.cast(app, name)],
    retention: RetentionPolicy.Workqueue,
    storage: StorageType.File,
  });
}

// provisionConsumer creates the durable consumer before the thrall does, with an AckWait of its
// own: one an operator or an older SDK left behind. The reader must attach to it as it is.
async function provisionConsumer(name: string, ackWaitMs: number): Promise<void> {
  const jsm = await nc!.jetstreamManager();
  await jsm.consumers.add(subjects.stream(app, name), {
    durable_name: name,
    ack_policy: AckPolicy.Explicit,
    filter_subject: subjects.cast(app, name),
    deliver_policy: DeliverPolicy.All,
    ack_wait: nanos(ackWaitMs),
  });
}

async function publishCasts(name: string, from: number, count: number): Promise<void> {
  const js = nc!.jetstream();
  for (let n = from; n < from + count; n++) {
    await js.publish(subjects.cast(app, name), encode({ v: 1, kind: "cast", op: "work", payload: { n } }));
  }
}

// publishLargeCasts publishes casts padded to about padBytes each and returns the size of the
// largest, as the mailbox accounts it (the length of its data).
async function publishLargeCasts(name: string, from: number, count: number, padBytes: number): Promise<number> {
  const js = nc!.jetstream();
  let largest = 0;
  for (let n = from; n < from + count; n++) {
    const data = encode({ v: 1, kind: "cast", op: "work", payload: { n, pad: "x".repeat(padBytes) } });
    largest = Math.max(largest, data.length);
    await js.publish(subjects.cast(app, name), data);
  }
  return largest;
}

async function consumerInfo(name: string): Promise<ConsumerInfo> {
  const jsm = await nc!.jetstreamManager();
  return jsm.consumers.info(subjects.stream(app, name), name);
}

const castNumber = (e: Envelope): number => (e.payload as { n: number }).n;

// serialCasts is the GenServer's cast route in miniature: each cast runs on the mailbox's
// serialized queue and gives its place back when its handler is done.
function serialCasts(mailbox: Mailbox, handle: (n: number) => Promise<void> | void): DurableCastHandler {
  return (e, slot) =>
    mailbox.enqueue(async () => {
      mailbox.started();
      try {
        await handle(castNumber(e));
      } finally {
        mailbox.finish(slot);
      }
    });
}

// startReader runs the durable reader of `name` on a connection of its own, as a thrall does, so
// the test looks at the consumer from the shared one while the reader holds its casts.
async function startReader(
  name: string,
  mailbox: Mailbox,
  onCast: DurableCastHandler,
  opts: { log?: Logger; maxDeliver?: number } = {},
) {
  const conn = await connect({ servers: url });
  const done = consumeDurableCast(conn, app, name, mailbox, opts.log ?? quiet, onCast, opts.maxDeliver);
  return {
    done,
    // stop drains the reader the way a thrall's drain does, then flushes its acks and disconnects.
    async stop(): Promise<void> {
      mailbox.close();
      await done;
      await conn.flush();
      await conn.close();
    },
    // crash ends the process the way a crash or a kill does: its connection is gone at once, and
    // nothing it still holds is acknowledged, terminated or reported in progress again.
    async crash(): Promise<void> {
      await conn.close();
    },
  };
}

async function until(condition: () => boolean | Promise<boolean>, timeoutMs = 5000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!(await condition())) {
    if (Date.now() > deadline) throw new Error("condition not met in time");
    await Bun.sleep(20);
  }
}

// rivalPuller keeps a second pull request open on the durable consumer from another connection,
// as a restarted process overlapping the old one would. Whatever the server delivers to it is a
// cast the reader let go of: the server only hands a cast to another puller once its AckWait has
// run out unreported. It acknowledges nothing, so what it got stays visible in the consumer.
async function rivalPuller(name: string) {
  const conn = await connect({ servers: url });
  const consumer = await conn.jetstream().consumers.get(subjects.stream(app, name), name);
  const got: number[] = [];
  let stopped = false;
  let fetching: Awaited<ReturnType<typeof consumer.fetch>> | undefined;
  const pulling = (async () => {
    while (!stopped) {
      fetching = await consumer.fetch({ max_messages: 1, expires: 1000 });
      if (stopped) fetching.stop();
      for await (const m of fetching) got.push(castNumber(decode(m.data)));
    }
  })();
  return {
    got,
    async stop(): Promise<void> {
      stopped = true;
      fetching?.stop();
      await pulling;
      await conn.close();
    },
  };
}

// gate is a promise the test opens when it wants: a handler that awaits it holds the mailbox.
function gate() {
  let open!: () => void;
  const opened = new Promise<void>((resolve) => (open = resolve));
  return { opened, open };
}

beforeAll(async () => {
  if (!hasServer) return;
  const started = await startServer();
  proc = started.proc;
  url = started.url;
  nc = await connect({ servers: url });
});

afterAll(async () => {
  if (nc) await nc.close();
  if (proc) {
    proc.kill();
    await proc.exited;
  }
  if (storeDir) rmSync(storeDir, { recursive: true, force: true });
});

test("durable cast drains in batches and preserves FIFO", async () => {
  if (!hasServer) return;
  const name = "q";
  await provisionCast(name);
  // More casts than one batch of 128, so FIFO holds across batch boundaries.
  const total = 300;
  await publishCasts(name, 0, total);

  const mailbox = new Mailbox(roomy, quiet);
  const got: number[] = [];
  const reader = await startReader(name, mailbox, serialCasts(mailbox, (n) => void got.push(n)));
  await until(() => got.length === total);
  await reader.stop();

  expect(got).toEqual(Array.from({ length: total }, (_, i) => i)); // no loss, FIFO
  expect(mailbox.snapshot().mailbox_depth).toBe(0);
  const info = await consumerInfo(name);
  expect(info.num_ack_pending).toBe(0);
  expect(info.num_redelivered).toBe(0);
});

test("durable cast processes nothing on an empty stream, and a drain stops it at once", async () => {
  if (!hasServer) return;
  const name = "idle";
  await provisionCast(name);

  const mailbox = new Mailbox(roomy, quiet);
  const processed: number[] = [];
  const reader = await startReader(name, mailbox, serialCasts(mailbox, (n) => void processed.push(n)));
  await Bun.sleep(500);
  expect(processed).toEqual([]); // an empty stream yields no casts

  // The fetch waiting for casts is cut short, not waited out.
  const stopping = Date.now();
  await reader.stop();
  expect(Date.now() - stopping).toBeLessThan(1000);
});

test("durable casts outliving the consumer's AckWait are reported in progress, not redelivered", async () => {
  if (!hasServer) return;
  const name = "slow";
  await provisionCast(name);
  // The consumer exists before the thrall, with an AckWait of 1 s - far below the 2.5 s a handler
  // takes: the first cast outlives it in its handler, the second while it waits its turn.
  await provisionConsumer(name, 1000);
  const total = 2;
  await publishCasts(name, 0, total);

  const mailbox = new Mailbox(roomy, quiet);
  const handled: number[] = [];
  const reader = await startReader(
    name,
    mailbox,
    serialCasts(mailbox, async (n) => {
      await Bun.sleep(2500);
      handled.push(n);
    }),
  );
  await until(() => mailbox.snapshot().mailbox_depth === total); // the reader holds both
  // A redelivery needs a pull request to land on; the rival keeps one open the whole time, so a
  // cast whose AckWait ran out unreported would reach it (and count as redelivered) at once.
  const rival = await rivalPuller(name);
  await until(() => handled.length === total, 10_000);
  await Bun.sleep(1500); // room for a late redelivery to show up, were there one
  await rival.stop();
  await reader.stop();

  expect(handled).toEqual([0, 1]); // each exactly once
  expect(rival.got).toEqual([]); // the server never let go of a cast the reader held
  const info = await consumerInfo(name);
  expect(info.delivered.consumer_seq).toBe(total); // delivered once each, to the reader
  expect(info.num_redelivered).toBe(0);
  expect(info.num_ack_pending).toBe(0);
  expect(info.config.ack_wait).toBe(nanos(1000)); // attached to the existing consumer, config untouched
}, 20_000);

test("a full mailbox pauses fetching; nothing is lost once it has room again", async () => {
  if (!hasServer) return;
  const name = "full";
  await provisionCast(name);
  const total = 20;
  await publishCasts(name, 0, total);

  const max = 4;
  const mailbox = new Mailbox({ max, maxBytes: 64 << 20 }, quiet);
  const hold = gate();
  const handled: number[] = [];
  const reader = await startReader(
    name,
    mailbox,
    serialCasts(mailbox, async (n) => {
      await hold.opened;
      handled.push(n);
    }),
  );

  // The reader fills the free places and takes no more: the batch holds its places in the mailbox,
  // and the server has handed out no more than the mailbox can hold. Measured at a standstill -
  // the first handler holds and the reader waits for room - since the server handles acks and
  // pull requests on separate queues and a count taken in passing could be either side of one.
  await until(() => mailbox.snapshot().mailbox_depth === max);
  await Bun.sleep(300); // a reader that kept fetching would show it by now
  expect(mailbox.snapshot().mailbox_depth).toBe(max);
  const held = await consumerInfo(name);
  expect(held.num_ack_pending).toBeLessThanOrEqual(max);
  expect(held.num_pending).toBe(total - max);
  expect(handled).toEqual([]);

  hold.open();
  await until(() => handled.length === total);
  await reader.stop();

  expect(handled).toEqual(Array.from({ length: total }, (_, i) => i)); // nothing lost, FIFO
  expect(mailbox.snapshot().mailbox_depth).toBe(0);
  const info = await consumerInfo(name);
  expect(info.num_ack_pending).toBe(0);
  expect(info.num_pending).toBe(0);
});

test("a backlog of large casts keeps the mailbox within its byte limit, so a call is admitted while it drains", async () => {
  if (!hasServer) return;
  const name = "large";
  await provisionCast(name);
  const total = 400;
  const castBytes = await publishLargeCasts(name, 0, total, 10 * 1024); // about 4 MiB of backlog
  const maxBytes = 1 << 20;
  const mailbox = new Mailbox({ max: 10_000, maxBytes }, quiet);

  // The bytes the mailbox holds right after each message takes its place: every cast, and the call.
  const heldAfterTake: number[] = [];
  const occupy = mailbox.occupy.bind(mailbox);
  mailbox.occupy = (bytes) => {
    const slot = occupy(bytes);
    heldAfterTake.push(mailbox.heldBytes);
    return slot;
  };

  // The first batch is asked for before any size is known, so it may overshoot; from then on a
  // core call has to find room while the backlog drains.
  const firstBatch = 128;
  let callAdmittedAfter = -1;
  const handled: number[] = [];
  const reader = await startReader(
    name,
    mailbox,
    serialCasts(mailbox, async (n) => {
      if (callAdmittedAfter < 0 && handled.length >= firstBatch) {
        const call = mailbox.admit(200);
        if (call) {
          callAdmittedAfter = handled.length;
          mailbox.release(call);
        }
      }
      await Bun.sleep(1);
      handled.push(n);
    }),
  );
  await until(() => handled.length === total, 20_000);
  await reader.stop();

  expect(handled).toEqual(Array.from({ length: total }, (_, i) => i)); // nothing lost, FIFO
  expect(heldAfterTake).toHaveLength(total + 1);
  expect(Math.max(...heldAfterTake.slice(firstBatch))).toBeLessThanOrEqual(maxBytes + castBytes);
  // Admitted soon after the first batch, with more than half the backlog still in the stream.
  expect(callAdmittedAfter).toBeGreaterThanOrEqual(firstBatch);
  expect(callAdmittedAfter).toBeLessThan(total / 2);
  expect(mailbox.heldBytes).toBe(0);
}, 30_000);

test("a cast larger than the byte limit is still taken and handled", async () => {
  if (!hasServer) return;
  const name = "huge";
  await provisionCast(name);
  const castBytes = await publishLargeCasts(name, 0, 2, 5 * 1024);
  await publishCasts(name, 2, 1);
  const mailbox = new Mailbox({ max: 10_000, maxBytes: 1000 }, quiet);
  expect(castBytes).toBeGreaterThan(1000);

  const handled: number[] = [];
  const reader = await startReader(name, mailbox, serialCasts(mailbox, (n) => void handled.push(n)));
  await until(() => handled.length === 3);
  await reader.stop();
  expect(handled).toEqual([0, 1, 2]);
});

// A batch of 128 such casts is more than the server's max_pending. While something keeps the process
// from reading, the server would disconnect it, and the casts on the way would come again only after
// the AckWait, behind later ones.
test("large casts arrive once and in order while the process is held up", async () => {
  if (!hasServer) return;
  const name = "megabytes";
  await provisionCast(name);
  const total = 150;
  await publishLargeCasts(name, 0, total, 900_000);

  const mailbox = new Mailbox(roomy, quiet);
  // The reader asks for casts as soon as it knows how much room there is. The first time, the process is
  // held up right after.
  const room = mailbox.room.bind(mailbox);
  let held = false;
  mailbox.room = (largest) => {
    if (!held) setTimeout(() => Bun.sleepSync(500), 1);
    held = true;
    return room(largest);
  };
  const handled: number[] = [];
  const reader = await startReader(
    name,
    mailbox,
    serialCasts(mailbox, (n) => {
      Bun.sleepSync(10);
      handled.push(n);
    }),
  );
  await until(() => handled.length >= total, 10_000);
  await reader.stop();
  expect(handled).toEqual(Array.from({ length: total }, (_, i) => i));
  const info = await consumerInfo(name);
  expect(info.delivered.consumer_seq).toBe(total); // delivered once each
}, 20_000);

test("with no room for another cast the reader waits for a release instead of asking again", async () => {
  if (!hasServer) return;
  const name = "noroom";
  await provisionCast(name);
  // A whole first batch and a few behind it: the first batch ends as soon as it is full, and the
  // reader is left with casts to take and no room for them.
  const total = 130;
  await publishLargeCasts(name, 0, total, 10 * 1024);
  // Room for three casts of this size by bytes, and for thousands by count.
  const mailbox = new Mailbox({ max: 10_000, maxBytes: 32 * 1024 }, quiet);
  let asked = 0;
  const room = mailbox.room.bind(mailbox);
  mailbox.room = (largest) => {
    asked++;
    return room(largest);
  };

  const hold = gate();
  const handled: number[] = [];
  const reader = await startReader(
    name,
    mailbox,
    serialCasts(mailbox, async (n) => {
      await hold.opened;
      handled.push(n);
    }),
  );
  await until(() => mailbox.snapshot().mailbox_depth === 128);
  await Bun.sleep(100); // the first batch is in and the reader has found no room
  const askedWhileHeld = asked;
  await Bun.sleep(300); // a reader that polled would ask again and again by now
  expect(asked).toBe(askedWhileHeld);
  expect(asked).toBeLessThanOrEqual(3);

  hold.open();
  await until(() => handled.length === total);
  await reader.stop();
  expect(handled).toEqual(Array.from({ length: total }, (_, i) => i));
});

test("a drain finishes the cast in its handler and leaves the rest of the batch for redelivery", async () => {
  if (!hasServer) return;
  const name = "drain";
  await provisionCast(name);
  // A short AckWait, so the casts left behind come back quickly to the next reader.
  await provisionConsumer(name, 1000);
  await publishCasts(name, 0, 5);

  const mailbox = new Mailbox(roomy, quiet);
  const hold = gate();
  const started: number[] = [];
  const handled: number[] = [];
  const reader = await startReader(
    name,
    mailbox,
    serialCasts(mailbox, async (n) => {
      started.push(n);
      await hold.opened;
      handled.push(n);
    }),
  );
  await until(() => started.length === 1 && mailbox.snapshot().mailbox_depth === 5);

  mailbox.close(); // the drain: cast 0 is in its handler, casts 1-4 wait their turn
  await publishCasts(name, 5, 1); // published after the drain began: never taken
  hold.open();
  await reader.stop();

  expect(handled).toEqual([0]); // the cast in hand finished, nothing after it was handed over
  expect(mailbox.snapshot().mailbox_depth).toBe(0); // the rest gave their places back
  const info = await consumerInfo(name);
  expect(info.ack_floor.stream_seq).toBe(1); // cast 0 acknowledged, the rest not

  // The next process gets everything the drained one left behind, each exactly once.
  const next = new Mailbox(roomy, quiet);
  const redelivered: number[] = [];
  const successor = await startReader(name, next, serialCasts(next, (n) => void redelivered.push(n)));
  await until(() => redelivered.length === 5);
  await Bun.sleep(300); // room for a duplicate to show up, were there one
  await successor.stop();
  expect([...redelivered].sort((a, b) => a - b)).toEqual([1, 2, 3, 4, 5]);
}, 15_000);

// --- The delivery ledger: a poison cast is given up, nothing else is (AE-086, deliveries.ts) ---

interface LogLine {
  level: "debug" | "info" | "warn" | "error";
  msg: string;
  fields: Fields;
}

// recordingLogger keeps every line it is given, for the assertions on what the reader logged.
function recordingLogger(): { log: Logger; lines: LogLine[] } {
  const lines: LogLine[] = [];
  const at =
    (level: LogLine["level"]) =>
    (msg: string, fields: Fields = {}): void =>
      void lines.push({ level, msg, fields });
  const log: Logger = { debug: at("debug"), info: at("info"), warn: at("warn"), error: at("error"), with: () => log };
  return { log, lines };
}

const ledgerStream = `KV_${subjects.deliveryBucket}`;
const ledgerKey = (name: string, streamSeq: number): string => `${app}.${name}.${streamSeq}`;

// ledgerValue is what the ledger holds under key: undefined for no key (or a deleted one).
async function ledgerValue(key: string): Promise<string | undefined> {
  const kv = await nc!.jetstream().views.kv(subjects.deliveryBucket);
  const entry = await kv.get(key);
  return entry?.operation === "PUT" ? entry.string() : undefined;
}

async function streamMessages(name: string): Promise<number> {
  const jsm = await nc!.jetstreamManager();
  return (await jsm.streams.info(subjects.stream(app, name))).state.messages;
}

const count = (values: number[], n: number): number => values.filter((v) => v === n).length;

// runUntilCrash is one lifetime of a thrall of `name` whose handler on cast `crashOn` ends the
// process: the handler starts, and the process dies while it runs. Every handler start is recorded
// in `starts`, every handler that ran to its end before the crash in `completed`.
async function runUntilCrash(name: string, crashOn: number, maxDeliver: number, starts: number[], completed: number[]): Promise<void> {
  const mailbox = new Mailbox(roomy, quiet);
  const dead = gate();
  const startsBefore = count(starts, crashOn);
  const reader = await startReader(
    name,
    mailbox,
    serialCasts(mailbox, async (n) => {
      starts.push(n);
      if (n === crashOn) await dead.opened; // still in its handler when the process dies
      else completed.push(n);
    }),
    { maxDeliver },
  );
  await until(() => count(starts, crashOn) === startsBefore + 1, 10_000);
  await reader.crash();
  dead.open(); // the dead process's code runs out against a closed connection, reaching nothing
  await reader.done;
}

test("max_deliver comes from AETHER_MAX_DELIVER when it is a positive integer, else the default", () => {
  expect(maxDeliverFromEnv({})).toBe(DEFAULT_MAX_DELIVER);
  expect(maxDeliverFromEnv({ AETHER_MAX_DELIVER: "3" })).toBe(3);
  expect(maxDeliverFromEnv({ AETHER_MAX_DELIVER: "1" })).toBe(1);
  for (const invalid of ["", "0", "-1", "+3", " 3", "3 ", "3.0", "abc", "0x3", "9223372036854775808"]) {
    expect(maxDeliverFromEnv({ AETHER_MAX_DELIVER: invalid })).toBe(DEFAULT_MAX_DELIVER);
  }
  // Go and Python accept anything up to int64: past what a JS number holds exactly it means no limit.
  expect(maxDeliverFromEnv({ AETHER_MAX_DELIVER: "9007199254740993" })).toBe(Number.MAX_SAFE_INTEGER);
});

test("a cast that keeps crashing its process is given up after max_deliver starts; the innocent casts of its batches survive", async () => {
  if (!hasServer) return;
  const name = "poison";
  await provisionCast(name);
  await provisionConsumer(name, 1000); // a short AckWait, so the casts of a dead process come back quickly
  const js = nc!.jetstream();
  await js.publish(subjects.cast(app, name), encode({ v: 1, kind: "cast", op: "work", id: "c-0", trace: "t-0", payload: { n: 0 } }));
  // Casts 1-3 ride in every batch behind the poison cast: each process dies before their turn, so
  // the server counts as many deliveries for them as for it.
  await publishCasts(name, 1, 3);

  const maxDeliver = 3;
  const starts: number[] = [];
  const completed: number[] = [];
  for (let run = 0; run < maxDeliver; run++) {
    await runUntilCrash(name, 0, maxDeliver, starts, completed);
  }
  expect(count(starts, 0)).toBe(maxDeliver);
  expect(await ledgerValue(ledgerKey(name, 1))).toBe(String(maxDeliver - 1)); // the first start is not counted

  // The next process gives cast 0 up without starting its handler, and handles the rest.
  const { log, lines } = recordingLogger();
  const mailbox = new Mailbox(roomy, quiet);
  const reader = await startReader(
    name,
    mailbox,
    serialCasts(mailbox, (n) => {
      starts.push(n);
      completed.push(n);
    }),
    { log, maxDeliver },
  );
  await until(() => completed.length === 3, 10_000);
  await until(async () => (await streamMessages(name)) === 0); // acknowledged and terminated alike
  await reader.stop();

  expect(count(starts, 0)).toBe(maxDeliver); // never started again
  expect([...completed].sort((a, b) => a - b)).toEqual([1, 2, 3]); // every innocent cast, exactly once
  expect(mailbox.snapshot().poison_total).toBe(1);
  expect(mailbox.snapshot().mailbox_depth).toBe(0);
  const errors = lines.filter((l) => l.level === "error");
  expect(errors).toEqual([
    {
      level: "error",
      msg: `durable cast given up as poison after ${maxDeliver} handler starts (max_deliver ${maxDeliver})`,
      fields: { op: "work", id: "c-0", trace: "t-0", stream_seq: 1, deliveries: maxDeliver + 1 },
    },
  ]);
  expect(lines.filter((l) => l.level === "warn")).toEqual([]);
  expect(await ledgerValue(ledgerKey(name, 1))).toBeUndefined(); // the poison cast's key is deleted
  const info = await consumerInfo(name);
  expect(info.num_ack_pending).toBe(0);
  expect(info.num_pending).toBe(0);
}, 30_000);

test("a redelivered cast that succeeds deletes its key; an escalating one deletes it before its acknowledgement", async () => {
  if (!hasServer) return;
  const name = "recover";
  await provisionCast(name);
  await provisionConsumer(name, 1000);
  await publishCasts(name, 0, 2);

  // The first process dies in cast 0's handler, with cast 1 waiting behind it.
  await runUntilCrash(name, 0, DEFAULT_MAX_DELIVER, [], []);

  // The next one gets both again. Cast 0 succeeds; cast 1 escalates, which acknowledges it at once.
  const mailbox = new Mailbox(roomy, quiet);
  const duringHandler = new Map<number, string | undefined>();
  let afterEscalation: string | undefined = "not escalated";
  const reader = await startReader(name, mailbox, (e, slot, ackDurable) =>
    mailbox.enqueue(async () => {
      mailbox.started();
      try {
        const n = castNumber(e);
        duringHandler.set(n, await ledgerValue(ledgerKey(name, n + 1)));
        if (n === 1) {
          await ackDurable();
          afterEscalation = await ledgerValue(ledgerKey(name, 2));
        }
      } finally {
        mailbox.finish(slot);
      }
    }),
  );
  await until(() => duringHandler.size === 2, 10_000);
  await until(async () => (await streamMessages(name)) === 0);
  await reader.stop();

  // Cast 0 started once before (uncounted) and once now: the count is written before the handler.
  expect(duringHandler.get(0)).toBe("1");
  // Cast 1 never started in the dead process, so its first real start is the one counted.
  expect(duringHandler.get(1)).toBe("1");
  expect(afterEscalation).toBeUndefined(); // deleted before the acknowledgement returned
  expect(await ledgerValue(ledgerKey(name, 1))).toBeUndefined();
  expect(await ledgerValue(ledgerKey(name, 2))).toBeUndefined();
  expect(mailbox.snapshot().poison_total).toBeUndefined();
}, 20_000);

test("with no ledger (its bucket can be neither opened nor created) nothing is given up", async () => {
  if (!hasServer) return;
  // A stream that already captures the ledger's subjects makes creating the bucket fail.
  const jsm = await nc!.jetstreamManager();
  await jsm.streams.delete(ledgerStream).catch(() => false);
  await jsm.streams.add({ name: "ledger_blocker", subjects: [`$KV.${subjects.deliveryBucket}.>`] });
  try {
    const name = "unledgered";
    await provisionCast(name);
    await provisionConsumer(name, 1000);
    await publishCasts(name, 0, 2);

    const maxDeliver = 2;
    const starts: number[] = [];
    const completed: number[] = [];
    for (let run = 0; run < maxDeliver + 1; run++) {
      await runUntilCrash(name, 0, maxDeliver, starts, completed);
    }

    const { log, lines } = recordingLogger();
    const mailbox = new Mailbox(roomy, quiet);
    const reader = await startReader(
      name,
      mailbox,
      serialCasts(mailbox, (n) => {
        starts.push(n);
        completed.push(n);
      }),
      { log, maxDeliver },
    );
    await until(() => completed.length === 2, 10_000);
    await reader.stop();

    expect(count(starts, 0)).toBe(maxDeliver + 2); // well past max_deliver, and still run
    expect([...completed].sort()).toEqual([0, 1]);
    expect(mailbox.snapshot().poison_total).toBeUndefined();
    expect(lines.filter((l) => l.level === "error")).toEqual([]);
    expect(lines.filter((l) => l.level === "warn").map((l) => l.msg)).toEqual([
      "delivery ledger unavailable: durable casts are never given up as poison",
    ]);
    expect(await streamMessages(name)).toBe(0);
  } finally {
    await jsm.streams.delete("ledger_blocker");
  }
}, 30_000);

test("a ledger that stops answering lets every cast run, with one warning per episode", async () => {
  if (!hasServer) return;
  const { log, lines } = recordingLogger();
  const ledger = await openDeliveryLedger(nc!, app, "flaky", 2, log);
  const redelivery = (streamSequence: number): Pick<JsMsg, "info"> => ({
    info: { deliveryCount: 3, streamSequence } as DeliveryInfo,
  });
  const warnings = () => lines.filter((l) => l.level === "warn").map((l) => l.msg);
  const unreachable = "delivery ledger unreachable: redelivered durable casts run without counting their handler starts";

  // While the ledger answers, it counts: the second start of a redelivered cast is its last.
  expect((await ledger.begin(redelivery(1))).poison).toBe(false);
  expect(await ledger.begin(redelivery(1))).toMatchObject({ poison: true, starts: 2 });
  // A first delivery never reaches the KV.
  expect((await ledger.begin({ info: { deliveryCount: 1, streamSequence: 1 } as DeliveryInfo })).poison).toBe(false);

  // The bucket goes away: every cast runs uncounted, and only the first failure warns.
  const jsm = await nc!.jetstreamManager();
  await jsm.streams.delete(ledgerStream);
  for (const seq of [1, 2, 3]) expect((await ledger.begin(redelivery(seq))).poison).toBe(false);
  expect(warnings()).toEqual([unreachable]);

  // It comes back: counting resumes and the episode is over, so the next failure warns again.
  await nc!.jetstream().views.kv(subjects.deliveryBucket, { history: 1 });
  expect((await ledger.begin(redelivery(4))).poison).toBe(false);
  expect(await ledgerValue(ledgerKey("flaky", 4))).toBe("1");
  await jsm.streams.delete(ledgerStream);
  expect((await ledger.begin(redelivery(4))).poison).toBe(false);
  expect(warnings()).toEqual([unreachable, unreachable]);
  expect(lines.filter((l) => l.level === "error")).toEqual([]);
  // nats-server 2.10 (the version CI and the embedded ether run) answers a read of a deleted KV
  // stream only when the JetStream request times out, 5 s for each of the four reads above.
}, 40_000);

test("a ledger entry that is not a count, or a deleted one, reads as no start", async () => {
  if (!hasServer) return;
  const { log, lines } = recordingLogger();
  const ledger = await openDeliveryLedger(nc!, app, "garbled", 2, log);
  const kv = await nc!.jetstream().views.kv(subjects.deliveryBucket);
  await kv.put(ledgerKey("garbled", 1), "three");

  const attempt = await ledger.begin({ info: { deliveryCount: 2, streamSequence: 1 } as DeliveryInfo });
  expect(attempt.poison).toBe(false); // read as 0, so this start is the first counted
  expect(await ledgerValue(ledgerKey("garbled", 1))).toBe("1");
  expect(lines.filter((l) => l.level === "warn").map((l) => l.msg)).toEqual(["ignoring a delivery ledger entry that is not a count"]);
  await attempt.end();
  expect(await ledgerValue(ledgerKey("garbled", 1))).toBeUndefined();

  // A deleted entry (a delete marker) reads as no start too, and is no reason for a warning.
  expect((await ledger.begin({ info: { deliveryCount: 3, streamSequence: 1 } as DeliveryInfo })).poison).toBe(false);
  expect(await ledgerValue(ledgerKey("garbled", 1))).toBe("1");
  expect(lines.filter((l) => l.level === "warn")).toHaveLength(1);
});
