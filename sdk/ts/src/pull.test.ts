import { afterAll, afterEach, beforeAll, beforeEach, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { AckPolicy, connect, headers, nanos, RetentionPolicy, StorageType, type Msg, type NatsConnection, type Subscription } from "nats";
import { parseAckSubject, Puller, pullMaxBytes, type StreamMessage } from "./pull";

// Tests of Puller, the fetch from a pull consumer. They mirror the Go SDK's pull_test.go, spawn
// `nats-server` if present and skip otherwise.

const serverBin = Bun.which("nats-server");
const hasServer = serverBin !== null;
const maxPayload = 12 * 1024 * 1024; // more than a batch otherwise has bytes

// Values that a message stored by anybody may have in its Status header: those the server uses, and one
// it does not.
const statuses = ["100", "404", "408", "409", "503", "whatever"];

let server: ReturnType<typeof Bun.spawn> | undefined;
let dir = "";
let nc: NatsConnection;
let puller: Puller;
const pullers: Puller[] = [];

beforeAll(async () => {
  if (!hasServer) return;
  const port = 24_000 + Math.floor(Math.random() * 1000);
  dir = mkdtempSync(join(tmpdir(), "aether-pull-"));
  const config = join(dir, "nats.conf");
  await Bun.write(config, `
    max_payload: ${maxPayload}
    no_auth_user: anyone
    authorization: { users: [
      { user: anyone, password: test },
      { user: deaf, password: test, permissions: { subscribe: { deny: "_INBOX.>" } } },
    ] }
  `);
  server = Bun.spawn([serverBin!, "-c", config, "-js", "-a", "127.0.0.1", "-p", String(port), "-sd", dir], { stdout: "ignore", stderr: "ignore" });
  for (let i = 0; i < 50 && !nc; i++) {
    nc = await connect({ servers: `nats://127.0.0.1:${port}` }).catch(() => Bun.sleep(100) as never);
  }
});

afterAll(async () => {
  await nc?.close();
  server?.kill();
  if (dir) rmSync(dir, { recursive: true, force: true });
});

beforeEach(async () => {
  if (!hasServer) return;
  const jsm = await nc.jetstreamManager();
  await jsm.streams.add({ name: "S", subjects: ["s"], retention: RetentionPolicy.Workqueue, storage: StorageType.Memory });
  await jsm.consumers.add("S", { durable_name: "c", ack_policy: AckPolicy.Explicit, ack_wait: nanos(30_000) });
  puller = open("S", "c");
});

afterEach(async () => {
  if (!hasServer) return;
  for (const p of pullers.splice(0)) p.close();
  await (await nc.jetstreamManager()).streams.delete("S");
});

function open(stream: string, consumer: string): Puller {
  const p = new Puller(nc, stream, consumer);
  pullers.push(p);
  return p;
}

// inside shows what a test cannot see from outside.
const inside = (p: Puller) => p as unknown as { next: string; inbox: { prefix: string; arrived: Msg[] }; requests: number; maxBytes(): number };

const store = async (...data: string[]) => {
  for (const d of data) await nc.jetstream().publish("s", d);
};
const dataOf = (msgs: StreamMessage[]) => msgs.map((m) => new TextDecoder().decode(m.data));

// fetched is what a fetch resolves with and how long it took.
async function fetched(batch: number, timeoutMs: number, p = puller): Promise<{ data: string[]; took: number }> {
  const start = performance.now();
  const msgs = await p.fetch(batch, timeoutMs);
  return { data: dataOf(msgs), took: performance.now() - start };
}

test.skipIf(!hasServer)("a stored message is delivered whatever its headers say, and can be acknowledged", async () => {
  for (const status of statuses) {
    const h = headers();
    h.set("Status", status);
    await nc.jetstream().publish("s", "", { headers: h });
  }
  await store("last");
  const msgs = await puller.fetch(100, 5_000);
  expect(dataOf(msgs)).toEqual([...statuses.map(() => ""), "last"]);
  let acks = 0;
  nc.subscribe("$JS.ACK.S.c.>", { max: 2 * msgs.length, callback: () => void acks++ });
  for (const m of msgs) {
    await m.ackSync();
    m.ack(); // a second time: nothing is sent
    await m.ackSync();
  }
  await nc.flush();
  expect(acks).toBe(msgs.length);
  const info = await (await nc.jetstreamManager()).consumers.info("S", "c");
  expect([info.num_ack_pending, info.num_pending]).toEqual([0, 0]);
});

test.skipIf(!hasServer)("a message knows its place in the stream and how often it was delivered", async () => {
  const jsm = await nc.jetstreamManager();
  await jsm.consumers.delete("S", "c");
  await jsm.consumers.add("S", { durable_name: "c", ack_policy: AckPolicy.Explicit, ack_wait: nanos(200) });
  await store("a", "b", "c");
  const [a] = await puller.fetch(1, 5_000);
  expect(a!.info).toEqual({ deliveryCount: 1, streamSequence: 1, deliverySequence: 1, pending: 2 });
  a!.term();
  const [b] = await puller.fetch(1, 5_000);
  await Bun.sleep(400); // past the ack wait
  const [again] = await puller.fetch(1, 5_000);
  expect(b!.info).toEqual({ deliveryCount: 1, streamSequence: 2, deliverySequence: 2, pending: 1 });
  expect(again!.info).toEqual({ deliveryCount: 2, streamSequence: 2, deliverySequence: 3, pending: 1 });
  for (let i = 0; i < 4; i++) {
    again!.working();
    await Bun.sleep(100);
  }
  expect((await jsm.consumers.info("S", "c")).num_redelivered).toBe(1);
  again!.ack();
  await nc.flush();
  expect((await jsm.streams.info("S")).state.messages).toBe(1);
});

test("the place in the stream is read from every form of the ack subject", () => {
  for (const subject of [
    "$JS.ACK.S.c.2.30.40.1700000000000000000.5",
    "$JS.ACK.hub.ACCHASH.S.c.2.30.40.1700000000000000000.5",
    "$JS.ACK.hub.ACCHASH.S.c.2.30.40.1700000000000000000.5.random",
  ]) {
    expect(parseAckSubject(subject)).toEqual({ deliveryCount: 2, streamSequence: 30, deliverySequence: 40, pending: 5 });
  }
});

test.skipIf(!hasServer)("a fetch does not wait for the batch to fill up", async () => {
  await store("0", "1", "2", "3", "4");
  for (const want of [["0", "1", "2"], ["3", "4"]]) {
    const { data, took } = await fetched(3, 10_000);
    expect(data).toEqual(want);
    expect(took).toBeLessThan(2_000);
  }
});

test.skipIf(!hasServer)("a fetch waits for the first message", async () => {
  const empty = await fetched(10, 300);
  expect(empty.data).toEqual([]);
  expect(empty.took).toBeGreaterThan(260);
  expect(inside(puller).requests).toBe(1);

  setTimeout(() => void store("late"), 200);
  const { data, took } = await fetched(10, 10_000);
  expect(data).toEqual(["late"]);
  expect(took).toBeLessThan(2_000);
});

test.skipIf(!hasServer)("what was on its way when a fetch gave up belongs to the next one", async () => {
  const answers = await scriptedConsumer((n, request) => {
    if (n === 1) setTimeout(() => nc.publish(request.reply!, "late", { reply: "ack.x" }), 200);
  });
  expect((await fetched(10, 100, answers.puller)).data).toEqual([]);
  while (inside(answers.puller).inbox.arrived.length === 0) await Bun.sleep(5);
  expect((await fetched(10, 10_000, answers.puller)).data).toEqual(["late"]);
  expect(answers.asked.length).toBe(1);
});

test.skipIf(!hasServer)("closing ends a fetch in progress and the subscription", async () => {
  setTimeout(() => puller.close(), 100);
  const { data, took } = await fetched(10, 10_000);
  expect(data).toEqual([]);
  expect(took).toBeLessThan(2_000);
  await nc.flush();
  await store("x");
  expect((await (await nc.jetstreamManager()).consumers.info("S", "c")).num_pending).toBe(1);
});

test.skipIf(!hasServer)("a batch is limited in messages and in bytes at once", async () => {
  const size = 900_000;
  const total = 20;
  await store(...Array.from({ length: total }, (_, n) => String(n).padEnd(size)));
  inside(puller).maxBytes = () => pullMaxBytes; // as with the server's default max_payload
  const taken: number[] = [];
  while (taken.length < total) {
    const batch = taken.length === 0 ? 3 : 100;
    const { data, took } = await fetched(batch, 10_000);
    expect(data.length).toBeLessThanOrEqual(batch);
    expect(data.length * size).toBeLessThanOrEqual(pullMaxBytes);
    expect(took).toBeLessThan(5_000);
    taken.push(...data.map(Number));
  }
  expect(taken).toEqual(Array.from({ length: total }, (_, n) => n));
});

test.skipIf(!hasServer)("the largest message the server takes fits into a batch", async () => {
  expect(maxPayload).toBeGreaterThan(pullMaxBytes);
  await store("x".repeat(maxPayload));
  expect((await fetched(10, 5_000)).data.length).toBe(1);
});

test.skipIf(!hasServer)("the inbox cannot be guessed", () => {
  const secrets = [puller, open("S", "c")].map((p) => inside(p).inbox.prefix.match(/^_INBOX\.([0-9a-f]{32})\.$/)?.[1]);
  expect(secrets[0]).toBeDefined();
  expect(secrets[1]).toBeDefined();
  expect(secrets[0]).not.toBe(secrets[1]);
});

test.skipIf(!hasServer)("a fetch to which nothing can come rejects at once", async () => {
  const deaf = await connect({ servers: nc.getServer(), user: "deaf", pass: "test" });
  const start = performance.now();
  await expect(new Puller(deaf, "S", "c").fetch(10, 4_000)).rejects.toThrow(/permission/i);
  expect(performance.now() - start).toBeLessThan(2_000);
  await deaf.close();
});

test.skipIf(!hasServer)("a consumer deleted during a fetch is reported", async () => {
  const jsm = await nc.jetstreamManager();
  setTimeout(() => void jsm.consumers.delete("S", "c"), 100);
  const start = performance.now();
  await expect(puller.fetch(10, 10_000)).rejects.toThrow("409");
  expect(performance.now() - start).toBeLessThan(5_000);
});

// The server's rarer answers come only under circumstances that are hard to bring about, so a scripted
// consumer gives them. answer gets the number of the request, from 1.
async function scriptedConsumer(answer: (n: number, request: Msg) => void): Promise<{ puller: Puller; asked: { batch: number; no_wait: boolean }[]; sub: Subscription }> {
  const p = open("none", "none");
  const subject = `scripted.${pullers.length}.${Math.random().toString(36).slice(2)}`;
  (p as unknown as { next: string }).next = subject;
  const asked: { batch: number; no_wait: boolean }[] = [];
  const sub = nc.subscribe(subject, {
    callback: (_err, request) => {
      asked.push(request.json());
      answer(asked.length, request);
    },
  });
  await nc.flush();
  return { puller: p, asked, sub };
}

// say answers as the server does when it has no message.
function say(subject: string, code: number): void {
  nc.publish(subject, "", { headers: headers(code, "said by the test") });
}

test.skipIf(!hasServer)("turned away while others wait for what there is, a fetch asks again and waits too", async () => {
  for (const code of [404, 408]) {
    const { puller: p, asked } = await scriptedConsumer((n, request) => {
      if (n === 1) say(request.reply!, code);
      else nc.publish(request.reply!, "x", { reply: "ack.x" });
    });
    expect((await fetched(10, 5_000, p)).data).toEqual(["x"]);
    expect(asked.map((r) => [r.batch, r.no_wait])).toEqual([[10, true], [1, false]]);
  }
});

test.skipIf(!hasServer)("a fetch does not ask forever", async () => {
  const { puller: p, asked } = await scriptedConsumer((_n, request) => say(request.reply!, 408));
  const { data, took } = await fetched(10, 300, p);
  expect(data).toEqual([]);
  expect(took).toBeGreaterThan(260);
  expect(asked.length).toBe(2);
});

test.skipIf(!hasServer)("the end of an earlier request says nothing about the present one", async () => {
  const { puller: p } = await scriptedConsumer((_n, request) => {
    const earlier = request.reply!.replace(/[^.]+$/, "earlier");
    say(earlier, 409);
    nc.publish(request.reply!, "a", { reply: "ack.x" });
    say(earlier, 408);
    nc.publish(request.reply!, "b", { reply: "ack.x" });
    say(request.reply!, 408);
  });
  expect((await fetched(10, 5_000, p)).data).toEqual(["a", "b"]);
});

test.skipIf(!hasServer)("a refusal is reported", async () => {
  for (const code of [400, 409, 503]) {
    const { puller: p } = await scriptedConsumer((_n, request) => say(request.reply!, code));
    await expect(p.fetch(10, 5_000)).rejects.toThrow(`the server refused to deliver: ${code}`);
  }
});
