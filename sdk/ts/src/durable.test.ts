import { test, expect, beforeAll, afterAll } from "bun:test";
import { AckPolicy, connect, DeliverPolicy, nanos, type ConsumerInfo, type NatsConnection } from "nats";
import { subjects } from "./subjects";
import { decode, encode, type Envelope } from "./envelope";
import { consumeDurableCast, type DurableCastHandler } from "./durable";
import { Mailbox, type MailboxLimits } from "./mailbox";
import type { Logger } from "./log";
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

// provisionCast creates the durable cast stream for `name` (as the lord would).
async function provisionCast(name: string): Promise<void> {
  const jsm = await nc!.jetstreamManager();
  await jsm.streams.add({
    name: subjects.stream(app, name),
    subjects: [subjects.cast(app, name)],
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
async function startReader(name: string, mailbox: Mailbox, onCast: DurableCastHandler) {
  const conn = await connect({ servers: url });
  const done = consumeDurableCast(conn, app, name, mailbox, quiet, onCast);
  return {
    done,
    // stop drains the reader the way a thrall's drain does, then flushes its acks and disconnects.
    async stop(): Promise<void> {
      mailbox.close();
      await done;
      await conn.flush();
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

  // The reader fills the vacancies and takes no more: the batch holds its places in the mailbox,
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
