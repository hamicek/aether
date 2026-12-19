import { afterAll, afterEach, beforeAll, beforeEach, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { AckPolicy, connect, headers, nkeys, RetentionPolicy, StorageType, type JetStreamManager, type NatsConnection } from "nats";
import { Client, sendConfirmedCast } from "./client";
import { drain, open, type Links } from "./connection";
import { newCtx } from "./ctx";
import { DeliveryLedger, openDeliveryLedger } from "./deliveries";
import { consumeDurableCast } from "./durable";
import { ENV_NKEY, ENV_NKEY_KV, ENV_NKEY_STORAGE, ENV_RIGHTS, identified, takeIdentity } from "./identity";
import { newLogger } from "./log";
import { Mailbox, mailboxLimitsFromEnv } from "./mailbox";
import { Puller } from "./pull";
import { rebuild, replayDirectly, ReplayIncompleteError } from "./rebuild";
import { SSEStream } from "./stream";
import { stateAPI, subjects } from "./subjects";

// Tests of a thrall whose streams are in another account, as they are with identities on. The server here is
// divided the way internal/ether/accounts.go divides the embedded one. They mirror the Go SDK's
// across_test.go, spawn `nats-server` if present and skip otherwise.

const serverBin = Bun.which("nats-server");
const hasServer = serverBin !== null;
const app = "app";
const stream = subjects.stream(app, "me");
const log = subjects.eventLogStream(app, "me");
const cast = identified.cast(app, "me", "other", "op");
const quiet = newLogger({ component: "test" });

const keys = Object.fromEntries(
  [ENV_NKEY, ENV_NKEY_STORAGE, ENV_NKEY_KV].map((env) => [env, nkeys.createUser()]),
) as Record<string, ReturnType<typeof nkeys.createUser>>;

let server: ReturnType<typeof Bun.spawn> | undefined;
let dir = "";
let url = "";
let lord: NatsConnection; // in the account of the state
let jsm: JetStreamManager; // the lord's
let links: Links;
let lost: string[] = []; // the connections "me" reported as closed for good

// service is one passage from an account to the state: what it is there, and what the account calls it.
const service = (inside: string, streamed = false) => ({ inside, outside: inside.replace("$JS.API", stateAPI), streamed });

beforeAll(async () => {
  if (!hasServer) return;
  const ledger = `KV_${subjects.deliveryBucket}`;
  const counts = `$KV.${subjects.deliveryBucket}.${app}.*.*`;
  const bus = [service("$JS.API.STREAM.INFO.*"), service(subjects.eventLog(app, "*")), service(identified.castsFromAnyone(app, "me"))];
  const storage = [
    service("$JS.API.STREAM.INFO.*"),
    service("$JS.API.DIRECT.GET.*", true),
    service("$JS.API.CONSUMER.INFO.*.*"),
    service("$JS.API.CONSUMER.MSG.NEXT.*.*"),
    service("$JS.ACK.>"),
    service(`$JS.API.DIRECT.GET.${ledger}.>`),
    { inside: counts, outside: `${stateAPI}.${counts}`, streamed: false },
  ];
  const exported = [...new Map([...bus, ...storage].map((s) => [s.inside, s])).values()];
  const imports = (services: typeof bus) => services.map((s) => `{ service: { account: STATE, subject: "${s.inside}" }, to: "${s.outside}" }`).join("\n");
  const user = (env: string) => `users: [{ nkey: ${keys[env].getPublicKey()} }]`;
  const port = 25_000 + Math.floor(Math.random() * 1000);
  dir = mkdtempSync(join(tmpdir(), "aether-across-"));
  await Bun.write(join(dir, "nats.conf"), `
    accounts {
      STATE { jetstream: enabled, users: [{ user: lord, password: test }]
        exports: [ ${exported.map((s) => `{ service: "${s.inside}"${s.streamed ? ", response_type: stream" : ""} }`).join("\n")} ] }
      BUS { ${user(ENV_NKEY)}, imports: [ ${imports(bus)} ] }
      STORAGE { ${user(ENV_NKEY_STORAGE)}, imports: [ ${imports(storage)} ] }
      KV { jetstream: enabled, ${user(ENV_NKEY_KV)} }
    }`);
  server = Bun.spawn([serverBin!, "-c", join(dir, "nats.conf"), "-js", "-a", "127.0.0.1", "-p", String(port), "-sd", dir], { stdout: "ignore", stderr: "ignore" });
  url = `nats://127.0.0.1:${port}`;
  for (let i = 0; i < 50 && !lord; i++) {
    lord = await connect({ servers: url, user: "lord", pass: "test" }).catch(() => Bun.sleep(100) as never);
  }
  jsm = await lord.jetstreamManager();
  await lord.jetstream().views.kv(subjects.deliveryBucket, { storage: StorageType.Memory });
});

afterAll(async () => {
  await lord?.close();
  server?.kill();
  if (dir) rmSync(dir, { recursive: true, force: true });
});

beforeEach(async () => {
  if (!hasServer) return;
  await jsm.streams.add({ name: stream, subjects: [identified.castsFromAnyone(app, "me")], retention: RetentionPolicy.Workqueue, storage: StorageType.Memory });
  await jsm.consumers.add(stream, { durable_name: "me", ack_policy: AckPolicy.Explicit });
  await jsm.streams.add({ name: log, subjects: [subjects.eventLog(app, "me")], storage: StorageType.Memory, allow_direct: true });
  lost = [];
  links = await connectAsMe(ENV_NKEY_STORAGE, ENV_NKEY_KV);
});

afterEach(async () => {
  if (!hasServer) return;
  await drain(links);
  for (const name of [stream, log]) await jsm.streams.delete(name);
});

// connectAsMe connects the thrall "me" with the key to the bus and those named.
function connectAsMe(...further: string[]): Promise<Links> {
  const seeds = [ENV_NKEY, ...further].map((env) => [env, new TextDecoder().decode(keys[env].getSeed())]);
  const env = { ...Object.fromEntries(seeds), AETHER_APP: app, AETHER_NAME: "me", [ENV_RIGHTS]: '{"calls":["me"],"replay":true}' };
  return open({ natsUrl: url, app, name: "me", identity: takeIdentity(env) }, "me", (account) => lost.push(account));
}

async function store(subject: string, ...data: string[]): Promise<void> {
  for (const d of data) await lord.jetstream().publish(subject, d);
}

const ctx = () => newCtx(links.bus, app, "me", quiet);
const replayed = (idle = 2_000) => replayDirectly(links.storage!, log, [] as unknown[], (event, all) => [...all, event], idle);
const oneTo = (count: number) => Array.from({ length: count }, (_, i) => i + 1);
const text = (data: Uint8Array) => new TextDecoder().decode(data);

// --- the mailbox ---

// An empty cast is a cast like any other: nothing behind it is lost on the way between the accounts.
test.skipIf(!hasServer)("every cast arrives once and in order, empty ones among them", async () => {
  const sent = oneTo(100).flatMap((i) => [String(i), ""]);
  await store(cast, ...sent);
  const puller = new Puller(links.storage!, stream, "me");
  const got: string[] = [];
  while (got.length < sent.length) {
    const msgs = await puller.fetch(128, 2_000);
    expect(msgs.length).toBeGreaterThan(0);
    expect(msgs.length).toBeLessThanOrEqual(128);
    for (const m of msgs) {
      got.push(text(m.data));
      expect(m.subject).toBe(cast);
      await m.ackSync();
    }
  }
  puller.close();
  expect(got).toEqual(sent);
  const info = await jsm.consumers.info(stream, "me");
  expect([info.num_pending, info.num_ack_pending, info.num_redelivered]).toEqual([0, 0, 0]);
});

test.skipIf(!hasServer)("a fetch waits for the first cast, and gives up in time", async () => {
  const puller = new Puller(links.storage!, stream, "me");
  let started = performance.now();
  expect(await puller.fetch(10, 300)).toEqual([]);
  expect(performance.now() - started).toBeGreaterThan(200);
  setTimeout(() => void store(cast, "late"), 200);
  started = performance.now();
  expect((await puller.fetch(10, 5_000)).map((m) => text(m.data))).toEqual(["late"]);
  expect(performance.now() - started).toBeLessThan(2_000);
  puller.close();
});

// The consumer hands out no more than max_ack_pending messages, though it says that others wait.
test.skipIf(!hasServer)("a fetch ends at the limit of unacknowledged casts", async () => {
  await jsm.consumers.update(stream, "me", { max_ack_pending: 3 });
  await store(cast, "1", "2", "3", "4", "5");
  const puller = new Puller(links.storage!, stream, "me");
  const started = performance.now();
  expect((await puller.fetch(10, 3_000)).map((m) => text(m.data))).toEqual(["1", "2", "3"]);
  expect(performance.now() - started).toBeLessThan(1_000);
  puller.close();
});

test.skipIf(!hasServer)("a fetch from a consumer that is gone fails", async () => {
  await jsm.consumers.delete(stream, "me");
  const puller = new Puller(links.storage!, stream, "me");
  await expect(puller.fetch(10, 1_000)).rejects.toThrow("refused to deliver");
  puller.close();
});

test.skipIf(!hasServer)("the durable reader handles what it finds, and acknowledges it", async () => {
  const sent = oneTo(300);
  await store(cast, ...sent.map((n) => JSON.stringify({ v: 1, kind: "cast", op: "op", payload: n })));
  const mailbox = new Mailbox(mailboxLimitsFromEnv({}), quiet);
  const got: unknown[] = [];
  const done = consumeDurableCast(links.storage!, app, "me", mailbox, quiet, async (e, slot) => {
    expect(String(slot.caller)).toBe("other");
    got.push(e.payload);
    mailbox.release(slot);
  });
  for (const end = Date.now() + 5_000; got.length < sent.length && Date.now() < end; ) await Bun.sleep(10);
  mailbox.close();
  await done;
  expect(got).toEqual(sent);
  // The reader does not wait for the server to take its acknowledgements in.
  const left = async () => (await jsm.streams.info(stream)).state.messages;
  for (const end = Date.now() + 5_000; (await left()) > 0 && Date.now() < end; ) await Bun.sleep(10);
  expect(await left()).toBe(0);
});

test.skipIf(!hasServer)("the starts of a cast are counted in the state", async () => {
  const ledger: DeliveryLedger = await openDeliveryLedger(links.storage!, app, "me", 3, quiet);
  const delivered = (deliveryCount: number) => ({ info: { deliveryCount, streamSequence: 7 } });
  await ledger.begin(delivered(2));
  const kv = await lord.jetstream().views.kv(subjects.deliveryBucket);
  expect((await kv.get(`${app}.me.7`))?.string()).toBe("1");
  await ledger.begin(delivered(3));
  const last = await ledger.begin(delivered(4));
  expect(last.poison).toBe(true);
  await last.end();
  expect((await kv.get(`${app}.me.7`))?.operation).toBe("DEL");
});

// --- the event log ---

test.skipIf(!hasServer)("a log is replayed whole, whatever was deleted from it", async () => {
  expect(await replayed()).toEqual([]);
  const events = oneTo(2 * 512 + 10);
  await store(subjects.eventLog(app, "me"), ...events.map(String));
  expect(await replayed()).toEqual(events);

  const deleted = [events.length, 513, 5, 1]; // events and sequences are the same numbers
  for (const seq of deleted) await jsm.streams.deleteMessage(log, seq);
  expect(await replayed()).toEqual(events.filter((n) => !deleted.includes(n)));
});

test.skipIf(!hasServer)("a log purged during its replay is at its end", async () => {
  await store(subjects.eventLog(app, "me"), ...oneTo(1_000).map(String));
  const got = await replayDirectly(links.storage!, log, 0, async (_event, n) => {
    if (n === 0) await jsm.streams.purge(log);
    return n + 1;
  }, 2_000);
  expect(got).toBeGreaterThan(0);
  expect(await replayed()).toEqual([]);
});

test.skipIf(!hasServer)("events larger than a batch holds come in more of them", async () => {
  const large = "x".repeat(900 * 1024);
  await store(subjects.eventLog(app, "me"), ...oneTo(20).map(() => JSON.stringify(large)));
  expect((await replayed()).map((e) => (e as string).length)).toEqual(oneTo(20).map(() => large.length));
});

// An event that did not arrive must not be passed over, whether others follow it in the batch or not.
test.skipIf(!hasServer).each([["first", 1], ["in a batch", 7], ["last of a batch", 512], ["last", 522]])("a lost event is noticed: the %s", async (_what, lost) => {
  await store(subjects.eventLog(app, "me"), ...oneTo(522).map(String));
  // The lord's connection stands between the replay and the state, and loses one event.
  const relay = lord.subscribe(`${stateAPI}.>`, {
    callback: (_err, request) => {
      const inbox = `relay.${Math.random()}`;
      const answers = lord.subscribe(inbox, {
        callback: (_err, m) => {
          const seq = m.headers?.get("Nats-Sequence");
          if (seq !== String(lost)) lord.publish(request.reply!, m.data, { headers: m.headers });
          if (!seq) answers.unsubscribe();
        },
      });
      lord.publish(request.subject.replace(stateAPI, "$JS.API"), request.data, { reply: inbox });
    },
  });
  try {
    await expect(replayDirectly(lord, log, 0, () => 0, 300)).rejects.toBeInstanceOf(ReplayIncompleteError);
  } finally {
    relay.unsubscribe();
  }
});

// It ends within the first batch: the events of that one may be here already, those of the next cannot be.
test.skipIf(!hasServer)("a replay whose connection ends fails", async () => {
  await store(subjects.eventLog(app, "me"), ...oneTo(1_000).map(String));
  const replay = replayDirectly(links.storage!, log, 0, async (_event, n) => {
    if (n === 100) await links.storage!.close();
    return n + 1;
  }, 5_000);
  await expect(replay).rejects.toBeInstanceOf(ReplayIncompleteError);
  await drain(links); // the thrall still ends in order, its last replies sent
  expect(links.bus.isClosed()).toBe(true);
  links = await connectAsMe();
});

// The server adds its headers to those an event was stored with. An event that has some of the same names is
// an event all the same.
test.skipIf(!hasServer)("an event stored with headers of the server's names is replayed like any other", async () => {
  const stored = [["Status", "404"], ["Status", "204"], ["Status", "500"], ["Description", "x"],
    ["Nats-Sequence", "77"], ["Nats-Sequence", "x"], ["Nats-Last-Sequence", "7"], ["Nats-Num-Pending", "0"]];
  for (const header of stored) {
    const h = headers();
    h.set(header[0], header[1]);
    await lord.jetstream().publish(subjects.eventLog(app, "me"), JSON.stringify(header), { headers: h });
  }
  expect(await replayed()).toEqual(stored);
});

// --- the connections of a thrall ---

test.skipIf(!hasServer)("a thrall appends, replays and casts with confirmation as it always has", async () => {
  await ctx().append({ n: 1 });
  await ctx().append({ n: 2 }, { dedupKey: "k" });
  await expect(ctx().append({ n: 2 }, { dedupKey: "k", rejectDuplicate: true })).rejects.toThrow(/duplicate/);
  expect(await rebuild(ctx(), 0, (event, sum) => sum + (event as { n: number }).n)).toBe(3);
  await sendConfirmedCast(links.bus, app, "me", "op", {}, {});
  expect((await jsm.streams.info(stream)).state.messages).toBe(1);
});

test.skipIf(!hasServer)("with the kv grant ctx.nats leads to the JetStream of the app", async () => {
  const kv = await ctx().nats.jetstream().views.kv("settings", { storage: StorageType.Memory });
  await kv.put("k", "v");
  expect((await kv.get("k"))?.string()).toBe("v");
  expect((await jsm.streams.names().next()).includes("KV_settings")).toBe(false);
});

test.skipIf(!hasServer)("without further keys there is one connection, and nothing to read", async () => {
  const plain = await connectAsMe();
  expect(plain.app).toBe(plain.bus);
  await expect(rebuild(newCtx(plain.bus, app, "me", quiet), 0, () => 0)).rejects.toThrow("no connection to its streams");
  await drain(plain);
  expect(plain.bus.isClosed()).toBe(true);
});

test.skipIf(!hasServer)("a thrall that cannot open all its connections opens none", async () => {
  const stranger = new TextDecoder().decode(nkeys.createUser().getSeed());
  const env = {
    [ENV_NKEY]: new TextDecoder().decode(keys[ENV_NKEY].getSeed()), [ENV_NKEY_STORAGE]: stranger,
    AETHER_APP: app, AETHER_NAME: "me", [ENV_RIGHTS]: "{}",
  };
  await expect(open({ natsUrl: url, app, name: "me", identity: takeIdentity(env) }, "me")).rejects.toThrow(/authorization/i);
});

// Calls and casts do not go over the connection a thrall with the kv grant finds in its Ctx, and neither do the
// events of the app. What takes that connection finds the right one by itself.
test.skipIf(!hasServer)("a Client and an SSEStream over ctx.nats of a thrall with the kv grant reach the others", async () => {
  expect(ctx().nats).not.toBe(links.bus);
  await new Client(ctx().nats, app).with({ trace: "t" }).castConfirmed("me", "op");
  expect((await jsm.streams.info(stream)).state.messages).toBe(1);

  const sse = new SSEStream(ctx());
  const http = createServer((req, res) => void sse.serveClient(req, res, "test.site.evt"));
  await new Promise<void>((listening) => http.listen(0, "127.0.0.1", listening));
  // The browser learns of the subscription only from the first event, so there is one until it does.
  const events = setInterval(() => links.bus.publish("test.site.evt", "heard"), 20);
  try {
    const response = await fetch(`http://127.0.0.1:${(http.address() as AddressInfo).port}`);
    const { value } = await response.body!.getReader().read();
    expect(text(value!)).toContain("data: heard");
  } finally {
    clearInterval(events);
    sse.close();
    http.close();
  }
});

// Without its streams or the JetStream of the app a thrall would look healthy and do nothing.
test.skipIf(!hasServer)("a connection closed for good is reported, unless the thrall is ending", async () => {
  const other = await connectAsMe(ENV_NKEY_STORAGE, ENV_NKEY_KV);
  await drain(other);
  await Bun.sleep(50);
  expect(lost).toEqual([]);
  await links.storage!.close();
  await Bun.sleep(50);
  expect(lost).toEqual(["storage"]);
  await links.app.close();
  await Bun.sleep(50);
  expect(lost).toEqual(["storage", "kv"]);
});
