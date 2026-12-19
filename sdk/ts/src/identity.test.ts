import { test, expect, beforeAll, afterAll, afterEach, describe } from "bun:test";
import { mkdtempSync, rmSync } from "fs";
import { tmpdir } from "os";
import { join } from "path";
import { AckPolicy, connect, ErrorCode, nkeys, RetentionPolicy, StorageType, type Msg, type NatsConnection, type Subscription } from "nats";
import { Client, sendConfirmedCast, startChild, stopChild } from "./client";
import { connectOptions, drain, open, type Env, type Links } from "./connection";
import { newCtx } from "./ctx";
import { decode, encode, type Envelope } from "./envelope";
import { ENV_NKEY, ENV_NKEY_KV, ENV_NKEY_STORAGE, ENV_RIGHTS, identified, mayAnswer, NotAllowedError, openMessage, parseFrom, takeIdentity, unknownCaller } from "./identity";
import { newLogger } from "./log";
import { Mailbox, mailboxReceiver } from "./mailbox";
import { rebuild } from "./rebuild";
import { request } from "./request";
import { stateAPI, subjects } from "./subjects";
import { handlerOf } from "./thrall";

// Tests of identities as one thrall sees them, mirroring the Go SDK's identity_test.go and
// internal/identity. The server here lets everybody do everything, so what is refused is refused by the
// SDK alone and a test can send what the server of a real node would never let through; the two together
// are tested by internal/lord. The bus tests spawn `nats-server` if present and skip otherwise.

type Proc = ReturnType<typeof Bun.spawn>;

const serverBin = Bun.which("nats-server");
const hasServer = serverBin !== null;
const sdk = join(import.meta.dir, "index.ts");
const app = "app";
const json = (v: unknown) => new TextEncoder().encode(JSON.stringify(v));

interface Rights {
  calls?: string[];
  spawn?: boolean;
  replay?: boolean;
}

const newSeed = () => new TextDecoder().decode(nkeys.createUser().getSeed());

// given is the environment the lord gives a thrall with an identity.
const given = (name: string, rights: Rights = {}): Record<string, string | undefined> => ({
  AETHER_APP: app,
  AETHER_NAME: name,
  [ENV_NKEY]: newSeed(),
  [ENV_NKEY_STORAGE]: newSeed(),
  [ENV_RIGHTS]: JSON.stringify({ calls: [], spawn: false, replay: false, ...rights }),
});

let server: Proc | undefined;
let storeDir = "";
let nc: NatsConnection; // somebody without an identity, who can send anything
let url = "";
const thralls: Proc[] = [];
const opened: Links[] = [];
const subs: Subscription[] = []; // of the running test: one left on "aether.>" would answer for every absent target

beforeAll(async () => {
  if (!hasServer) return;
  const port = 23000 + Math.floor(Math.random() * 1000);
  storeDir = mkdtempSync(join(tmpdir(), "aether-identity-"));
  const config = join(storeDir, "nats.conf");
  // Everybody is in one account here, which takes the requests for the state under their prefix too.
  // Reading across real accounts is in across.test.ts.
  await Bun.write(config, `mappings: { "${stateAPI}.>": "$JS.API.>" }`);
  server = Bun.spawn([serverBin!, "-c", config, "-js", "-a", "127.0.0.1", "-p", String(port), "-sd", storeDir], { stdout: "ignore", stderr: "ignore" });
  url = `nats://127.0.0.1:${port}`;
  for (let i = 0; i < 50 && !nc; i++) {
    try {
      nc = await connect({ servers: url });
    } catch {
      await Bun.sleep(100);
    }
  }
  if (!nc) throw new Error("nats-server did not start");
});

afterEach(() => {
  for (const sub of subs.splice(0)) sub.unsubscribe();
});

afterAll(async () => {
  for (const p of thralls) p.kill();
  for (const links of opened) await drain(links).catch(() => {}); // a test has closed some already
  if (nc) await nc.close();
  server?.kill();
  if (storeDir) rmSync(storeDir, { recursive: true, force: true });
});

// as connects this process as the thrall name with the given rights.
async function as(name: string, rights: Rights = {}): Promise<NatsConnection> {
  const env: Env = { natsUrl: url, app, name, identity: takeIdentity(given(name, rights)) };
  const links = await open(env, name);
  opened.push(links);
  return links.bus;
}

// heard collects the messages that come on subject.
async function heard(subject: string): Promise<Msg[]> {
  const msgs: Msg[] = [];
  subs.push(nc.subscribe(subject, { callback: (_err, msg) => void msgs.push(msg) }));
  await nc.flush();
  return msgs;
}

async function until(what: string, done: () => boolean, ms = 10_000): Promise<void> {
  for (const end = Date.now() + ms; !done(); await Bun.sleep(10)) {
    if (Date.now() > end) throw new Error(`timed out waiting for ${what}`);
  }
}

// --- the key and the rights ---

test("the keys are taken out of the environment, and without one there is no identity", () => {
  const env = { ...given("me", { calls: ["memory"] }), [ENV_NKEY_KV]: newSeed() };
  expect(takeIdentity(env)?.name).toBe("me");
  for (const key of [ENV_NKEY, ENV_NKEY_STORAGE, ENV_NKEY_KV]) expect(env).not.toHaveProperty(key);
  expect(takeIdentity(env)).toBeUndefined();
  expect(takeIdentity({})).toBeUndefined();
});

test("an identity does not show its key when it is logged", () => {
  const env = given("me");
  const seed = env[ENV_NKEY]!;
  const own = takeIdentity(env)!;
  const shown = JSON.stringify(own) + Bun.inspect(own);
  expect(shown).not.toContain(seed);
  expect(shown).not.toContain(String(seed.charCodeAt(0)) + "," + String(seed.charCodeAt(1)));
});

test("rights that cannot be read stop the thrall, and the key is gone all the same", () => {
  for (const rights of [undefined, "", "{", '{"calls":[""]}', '{"calls":["a.b"]}']) {
    const env = { ...given("me"), [ENV_RIGHTS]: rights };
    expect(() => takeIdentity(env)).toThrow();
    expect(env).not.toHaveProperty(ENV_NKEY);
  }
  // Go writes an empty list as null when it was never set.
  expect(takeIdentity({ ...given("me"), [ENV_RIGHTS]: '{"calls":null}' })!.mayCall(app, "memory", "find")).toBe(false);
});

test("a definition named otherwise than its identity does not start", async () => {
  const env: Env = { natsUrl: "nats://127.0.0.1:1", app, name: "me", identity: takeIdentity(given("me")) };
  await expect(open(env, "you")).rejects.toThrow('the thrall calls itself "you" but the lord gave it the identity of "me"');
});

// --- sending ---

test("what the manifest does not allow fails at once and reaches nobody", async () => {
  if (!hasServer) return;
  const conn = await as("strict", { calls: ["registry:describe"] });
  const client = new Client(conn, app);
  const all = await heard("aether.>");
  const started = Date.now();

  await expect(client.call("memory", "find")).rejects.toBeInstanceOf(NotAllowedError);
  await expect(client.call("registry", "unregister")).rejects.toBeInstanceOf(NotAllowedError);
  // waitForTarget is for a target that is not up yet, not for one that will never be allowed
  await expect(client.call("memory", "find", {}, { waitForTargetMs: 5000 })).rejects.toBeInstanceOf(NotAllowedError);
  await expect(client.call("registry", "describe", {}, { app: "other" })).rejects.toBeInstanceOf(NotAllowedError);
  expect(() => client.cast("memory", "store")).toThrow(NotAllowedError);
  expect(() => client.cast("registry", "describe", {}, { app: "other" })).toThrow(NotAllowedError);
  await expect(sendConfirmedCast(conn, app, "memory", "store", {}, {})).rejects.toBeInstanceOf(NotAllowedError);
  await expect(startChild(conn, { name: "kid", cmd: "true" })).rejects.toBeInstanceOf(NotAllowedError);
  await expect(stopChild(conn, "kid")).rejects.toBeInstanceOf(NotAllowedError);
  const ctx = newCtx(conn, app, "strict", newLogger({ component: "test" }));
  await expect(rebuild(ctx, 0, (_event, n) => n)).rejects.toBeInstanceOf(NotAllowedError);

  expect(Date.now() - started).toBeLessThan(1000);
  await conn.flush();
  await nc.flush();
  expect(all.map((m) => m.subject)).toEqual([]);
});

test("calls, casts and requests to the lord carry the sender and the operation in their subject", async () => {
  if (!hasServer) return;
  const conn = await as("sender", { calls: ["memory"], spawn: true });
  const client = new Client(conn, app);
  const all = await heard("aether.>");

  client.cast("memory", "a.b");
  await expect(client.call("memory", "find", {}, { timeoutMs: 100 })).rejects.toThrow();
  await startChild(conn, { name: "kid", cmd: "true", calls: ["memory"], grants: ["kv"], eventLogUse: "audit" }, { timeoutMs: 100 }).catch(() => {});
  await until("the messages", () => all.length === 3);

  expect(all.map((m) => m.subject)).toEqual([
    "aether.app.memory.cast.sender.a=2Eb",
    "aether.app.memory.call.sender.find",
    "aether._lord.ctl.sender",
  ]);
  for (const m of all.slice(1)) expect(m.reply).toStartWith("_INBOX.id.sender.");
  expect((decode(all[2].data) as Envelope).payload).toMatchObject({ calls: ["memory"], grants: ["kv"], event_log_use: "audit" });
});

test("a confirmed cast is deduplicated for each sender on its own", async () => {
  if (!hasServer) return;
  const jsm = await nc.jetstreamManager();
  const stream = subjects.stream(app, "box");
  await jsm.streams.add({
    name: stream,
    subjects: [identified.castsFromAnyone(app, "box")],
    retention: RetentionPolicy.Workqueue,
    storage: StorageType.Memory,
  });
  const stored = async () => (await jsm.streams.info(stream)).state.messages;
  const [one, two] = [await as("one", { calls: ["box"] }), await as("two", { calls: ["box"] })];

  for (const conn of [one, one, two]) await sendConfirmedCast(conn, app, "box", "put", {}, { idempotencyKey: "order-42" });
  expect(await stored()).toBe(2);
});

test("a thrall with an identity does not ask about the account", async () => {
  if (!hasServer) return;
  const asked = await heard("$JS.API.INFO");
  const conn = await as("modest", { calls: ["nobody"] });
  await sendConfirmedCast(conn, app, "nobody", "put", {}, { timeoutMs: 500 }).catch(() => {});
  await nc.flush();
  expect(asked.length).toBe(0);
});

// --- replies ---

test("every request expects its reply under a secret of its own, all on one subscription", async () => {
  if (!hasServer) return;
  const conn = await as("asker", { calls: ["*"] });
  const asked: string[] = [];
  nc.subscribe("echo", {
    callback: (_err, msg) => {
      asked.push(msg.reply!);
      msg.respond(msg.data);
    },
  });
  await nc.flush();
  const subscriptions = () => (conn as unknown as { protocol: { subscriptions: { size(): number } } }).protocol.subscriptions.size();

  await request(conn, "echo", json(0), 1000);
  const before = subscriptions();
  const replies = await Promise.all(Array.from({ length: 50 }, (_, i) => request(conn, "echo", json(i), 1000)));

  expect(replies.map((m) => m.json<number>())).toEqual(Array.from({ length: 50 }, (_, i) => i));
  expect(subscriptions()).toBe(before);
  expect(new Set(asked).size).toBe(51);
  for (const inbox of asked) expect(inbox).toMatch(/^_INBOX\.id\.asker\.[0-9a-f]{32}\.[0-9a-f]{32}$/);
});

test("the inboxes of the library carry a secret of the connection", async () => {
  if (!hasServer) return;
  const asked = await heard("$JS.API.>");
  const secrets: string[] = [];
  for (const conn of [await as("reader"), await as("reader")]) {
    asked.length = 0;
    const jsm = await conn.jetstreamManager();
    await jsm.streams.add({ name: "inboxes", subjects: ["inboxes"], storage: StorageType.Memory });
    await jsm.consumers.add("inboxes", { durable_name: "reader" });
    const consumer = await conn.jetstream().consumers.get("inboxes", "reader");
    for await (const _ of await consumer.fetch({ max_messages: 1, expires: 1000 }));
    await conn.flush();
    await until("the fetch", () => asked.some((m) => m.subject.startsWith("$JS.API.CONSUMER.MSG.NEXT.")));

    const found = asked.map((m) => m.reply!.match(/^_INBOX\.id\.reader\.([0-9a-f]{32})\../)?.[1]);
    expect(new Set(found).size).toBe(1);
    expect(found[0]).toBeDefined();
    secrets.push(found[0]!);
  }
  expect(secrets[0]).not.toBe(secrets[1]);
  expect(connectOptions({ natsUrl: url, app, name: "reader" }).inboxPrefix).toBeUndefined();
});

test("only the first reply counts, and one nobody waits for is dropped", async () => {
  if (!hasServer) return;
  const conn = await as("twice", { calls: ["*"] });
  nc.subscribe("double", {
    callback: (_err, msg) => {
      msg.respond(json("first"));
      msg.respond(json("second"));
    },
  });
  await nc.flush();
  expect((await request(conn, "double", json(0), 1000)).json<string>()).toBe("first");
  expect((await request(conn, "double", json(0), 1000)).json<string>()).toBe("first");
});

test("a request fails as nc.request does: nobody there, nobody answers, the connection ends", async () => {
  if (!hasServer) return;
  const conn = await as("unlucky", { calls: ["*"] });
  await heard("silence");
  await expect(request(conn, "silence", json(0), 0)).rejects.toMatchObject({ code: ErrorCode.InvalidOption });
  await expect(request(conn, "nowhere", json(0), 5000)).rejects.toMatchObject({ code: ErrorCode.NoResponders });
  await expect(request(conn, "silence", json(0), 100)).rejects.toMatchObject({ code: ErrorCode.Timeout });

  const started = Date.now();
  const waiting = request(conn, "silence", json(0), 10_000).catch((err) => err);
  await conn.close();
  expect((await waiting).code).toBe(ErrorCode.ConnectionClosed);
  expect(Date.now() - started).toBeLessThan(2000);
});

// --- reading a message ---

test("a message stands by its subject", () => {
  const subject = "aether.app.me.call.runner.find";
  const good = { v: 1, kind: "call", op: "find" };
  expect(String(openMessage(true, parseFrom(subject), json(good)).caller)).toBe("runner");
  expect(openMessage(true, parseFrom("aether.app.me.cast._operator.="), json({ v: 1, kind: "cast" })).caller.operator).toBe(true);

  for (const e of [{ ...good, kind: "cast" }, { ...good, op: "drop" }, { ...good, op: undefined }, { ...good, op: 5 }, { ...good, op: ["find"] }, {}, null, [], 1, "find"]) {
    expect(() => openMessage(true, parseFrom(subject), json(e))).toThrow();
  }
  expect(() => openMessage(true, parseFrom(subject), new TextEncoder().encode("{"))).toThrow();
  expect(() => openMessage(true, parseFrom("aether.app.me.call"), json(good))).toThrow();
  // with identities off nothing is checked and nobody is known
  expect(openMessage(false, undefined, json({ ...good, op: "drop" })).caller).toBe(unknownCaller);
});

test("with identities off a deadline that is not a number is none", () => {
  const open = (data: unknown) => openMessage(false, undefined, json(data)).e;
  for (const deadline of [{ toString: 1 }, "5", [], null, true]) expect(open({ kind: "call", deadline }).deadline).toBeUndefined();
  expect(open({ kind: "call", deadline: 5 }).deadline).toBe(5);
  for (const e of [null, 5, []]) expect(() => open(e)).toThrow("not an object");
});

test("an operation finds only what the thrall has for it", () => {
  const own = { find: 1, toString: 2 };
  expect([handlerOf(own, "find"), handlerOf(own, "toString")]).toEqual([1, 2]);
  for (const op of ["constructor", "__proto__", "valueOf", "", "nope"]) expect([op, handlerOf(own, op)]).toEqual([op, undefined]);
  expect(handlerOf(undefined, "find")).toBeUndefined();
  class Handlers {
    find() {}
  }
  const made = new Handlers() as unknown as Record<string, () => void>; // a definition may be an instance of a class
  expect(handlerOf(made, "find")).toBe(made.find!);
  expect(handlerOf(made, "constructor")).toBeUndefined();
});

test("a message may want its reply only in an inbox of its sender", () => {
  const from = parseFrom("aether.app.me.call.runner.find");
  expect(mayAnswer(from, undefined)).toBe(true);
  expect(mayAnswer(from, "_INBOX.id.runner.x")).toBe(true);
  expect(mayAnswer(undefined, "_INBOX.id.runner.x")).toBe(false);
  for (const reply of ["_INBOX.id.memory.x", "_INBOX.id.runner2.x", "_INBOX.x", "aether.app.memory.call.me.drop", "$JS.API.STREAM.DELETE.x"]) {
    expect([reply, mayAnswer(from, reply)]).toEqual([reply, false]);
  }
});

test("a message that is dropped takes no place, and a full mailbox answers its sender only", () => {
  const log = newLogger({ component: "test" });
  log.warn = () => {};
  const mailbox = new Mailbox({ max: 1, maxBytes: 1 << 20 }, log);
  const taken: string[] = [];
  const receive = mailboxReceiver(mailbox, { call: (_e, _r, slot) => void taken.push(String(slot.caller)), cast: () => {} }, log, true);
  const answered: string[] = [];
  const send = (reply: string, op = "find") =>
    receive({
      subject: "aether.app.me.call.runner.find",
      reply,
      data: json({ v: 1, id: "1", kind: "call", op }),
      respond: () => (answered.push(reply), true),
    } as Parameters<typeof receive>[0]);

  send("_INBOX.id.memory.x");
  send("_INBOX.id.runner.x", "drop");
  expect([taken.length, mailbox.snapshot().mailbox_depth, answered.length]).toEqual([0, 0, 0]);
  send("_INBOX.id.runner.x");
  expect(taken).toEqual(["runner"]);
  send("_INBOX.id.memory.x"); // full by now: the refusal must not go there either
  send("_INBOX.id.runner.x", "drop");
  expect(answered).toEqual([]);
  send("_INBOX.id.runner.y");
  expect(answered).toEqual(["_INBOX.id.runner.y"]);
});

// --- whole thralls ---

// The witness reports on seen.<name> who sent each message it handled, and on init.<name> what its Ctx
// from init says and whether it or a program it starts can see the key.
const witness = `import { start, startFSM, startEvent, startWeb } from ${JSON.stringify(sdk)};
import { spawnSync } from "child_process";
const name = process.env.AETHER_NAME;
const say = (ctx, what, v) => ctx.nats.publish(what + "." + name, JSON.stringify(v));
const init = (ctx) => {
  const child = spawnSync("env", { env: process.env }).stdout.toString();
  say(ctx, "init", { caller: String(ctx.caller), known: ctx.caller.known, key: "AETHER_NATS_NKEY" in process.env || child.includes("AETHER_NATS_NKEY=") });
  return 0;
};
let runs = 0;
const see = (ctx, op) => say(ctx, "seen", { caller: String(ctx.caller), runner: ctx.caller.is("runner"), op, run: ++runs });
const kinds = {
  GenServer: () => start({
    name, init, idempotent: true,
    handleCall: { work: (p, s, ctx) => (see(ctx, "work"), [runs, s]) },
    handleCast: { work: (p, s, ctx) => (see(ctx, "work"), s) },
  }),
  FSM: () => startFSM({
    name, init, initial: "on",
    states: { on: { on: {
      work: { fn: (ev, data, ctx) => (see(ctx, "work"), { data, timeout: { after: 20, op: "tick" } }) },
      tick: { fn: (ev, data, ctx) => (see(ctx, "tick"), { data }) },
    } } },
  }),
  web: () => startWeb({ name, init, serve: async (req, shared, ctx) => {
    await Bun.sleep(Math.random() * 30);
    return { status: 200, body: String(ctx.caller) };
  } }),
  gen_event: () => startEvent({ name, handlers: { w: { init, handleEvent: (ev, s, ctx) => (see(ctx, ev.op), s) } } }),
};
await kinds[process.env.WITNESS_KIND]();`;

interface Seen {
  caller: string;
  runner: boolean;
  op: string;
  run: number;
}

class Witness {
  readonly seen: Seen[] = [];
  init: { caller: string; known: boolean; key: boolean } | undefined;

  private constructor(readonly name: string) {}

  static async start(kind: string, name: string, opts: { durable?: boolean; identity?: boolean } = {}): Promise<Witness> {
    const w = new Witness(name);
    nc.subscribe(`seen.${name}`, { callback: (_err, msg) => void w.seen.push(msg.json<Seen>()) });
    nc.subscribe(`init.${name}`, { callback: (_err, msg) => void (w.init = msg.json()) });
    if (opts.durable) {
      const jsm = await nc.jetstreamManager();
      await jsm.streams.add({
        name: subjects.stream(app, name),
        subjects: [identified.castsFromAnyone(app, name)],
        retention: RetentionPolicy.Workqueue,
        storage: StorageType.Memory,
      });
      await jsm.consumers.add(subjects.stream(app, name), { durable_name: name, ack_policy: AckPolicy.Explicit });
    }
    await nc.flush();
    const env: Record<string, string | undefined> = {
      ...process.env,
      ...(opts.identity === false ? { AETHER_APP: app, AETHER_NAME: name } : given(name)),
      AETHER_NATS_URL: url,
      AETHER_LOG_LEVEL: "error",
      WITNESS_KIND: kind,
      ...(opts.durable ? { AETHER_DURABLE: "1" } : {}),
    };
    thralls.push(Bun.spawn(["bun", "--eval", witness], { env: env as Record<string, string>, stdout: "ignore", stderr: "inherit" }));
    const up = opts.identity === false ? new Client(nc, app) : new Client(await as("prober", { calls: ["*"] }), app);
    await up.call(name, "_ready_probe", {}, { waitForTargetMs: 10_000 }).catch(() => undefined);
    return w;
  }

  // send publishes a message as the server would let it through from caller, with any envelope.
  send(verb: "call" | "cast", caller: string, op: string, e: object = {}, reply?: string): void {
    const subject = identified[verb](app, this.name, caller, op);
    nc.publish(subject, json({ v: 1, id: crypto.randomUUID(), kind: verb, op, payload: {}, ...e }), reply ? { reply } : undefined);
  }
}

const witnesses = [
  { label: "GenServer", kind: "GenServer", verb: "call", durable: false },
  { label: "GenServer cast", kind: "GenServer", verb: "cast", durable: false },
  { label: "durable GenServer", kind: "GenServer", verb: "cast", durable: true },
  { label: "FSM", kind: "FSM", verb: "call", durable: false },
  { label: "durable FSM", kind: "FSM", verb: "cast", durable: true },
  { label: "gen_event", kind: "gen_event", verb: "cast", durable: false },
  { label: "durable gen_event", kind: "gen_event", verb: "cast", durable: true },
] as const;

describe.each([...witnesses])("$label", ({ label, kind, verb, durable }) => {
  test("the handler learns who sent the message, and what does not stand by its subject never reaches it", async () => {
    if (!hasServer) return;
    const w = await Witness.start(kind, `w-${label.toLowerCase().replaceAll(" ", "-")}`, { durable });
    expect(w.init).toEqual({ caller: "unknown", known: false, key: false });

    w.send(verb, "runner", "work", {}, verb === "call" ? "_INBOX.id.runner.x" : undefined);
    w.send(verb, "runner", "status", { op: "work" }); // allowed status, runs work
    w.send(verb, "runner", "work", { kind: verb === "call" ? "cast" : "call" });
    w.send(verb, "runner", "work", { from: "memory" }); // what the envelope says of its sender counts for nothing
    if (!durable) w.send(verb, "runner", "work", {}, "_INBOX.id.memory.x");
    w.send(verb, "_operator", "work");

    const work = () => w.seen.filter((s) => s.op === "work");
    await until("the operator's message", () => work().some((s) => s.caller === "_operator"));
    expect(work().map((s) => [s.caller, s.runner])).toEqual([["runner", true], ["runner", true], ["_operator", false]]);
    if (kind === "FSM") {
      // a timer is the machine's own event: nobody sent it
      await until("the state timeout", () => w.seen.some((s) => s.op === "tick"));
      for (const s of w.seen.filter((s) => s.op === "tick")) expect(s.caller).toBe("unknown");
    }
  }, 20_000);
});

test("an idempotency key belongs to its caller", async () => {
  if (!hasServer) return;
  const w = await Witness.start("GenServer", "keyed");
  const one = new Client(await as("runner", { calls: ["*"] }), app);
  const two = new Client(await as("memory", { calls: ["*"] }), app);
  const opts = { idempotencyKey: "order-42" };

  expect(await one.call<number>("keyed", "work", {}, opts)).toBe(1);
  expect(await one.call<number>("keyed", "work", {}, opts)).toBe(1); // the cached reply
  expect(await two.call<number>("keyed", "work", {}, opts)).toBe(2); // another operation, not a look at the first
  one.cast("keyed", "work", {}, opts); // the same key as the call: skipped
  one.cast("keyed", "work", {}, { idempotencyKey: "order-43" });
  await until("the first cast", () => w.seen.length === 3);
  two.cast("keyed", "work", {}, { idempotencyKey: "order-43" });
  await until("the second cast", () => w.seen.length === 4);
  expect(w.seen.map((s) => s.caller)).toEqual(["runner", "memory", "runner", "memory"]);
});

test("without identities nobody is known and the subjects stay as they were", async () => {
  if (!hasServer) return;
  const w = await Witness.start("GenServer", "plain", { identity: false });
  const messages = await heard(`aether.${app}.plain.>`);
  await new Client(nc, app).call("plain", "work");
  await until("the call", () => w.seen.length === 1);
  expect(messages.map((m) => m.subject)).toEqual([subjects.call(app, "plain")]);
  expect(w.seen[0]).toMatchObject({ caller: "unknown", runner: false });
});

test("a thrall that serves calls concurrently tells the caller of each", async () => {
  if (!hasServer) return;
  const w = await Witness.start("web", "web");
  const callers = Array.from({ length: 10 }, (_, i) => `caller${i}`);
  const clients = await Promise.all(callers.map(async (name) => new Client(await as(name, { calls: ["web"] }), app)));
  const answers = await Promise.all(clients.map((c) => c.call<{ body: string }>("web", "http_request", { method: "GET", path: "/" })));
  expect(answers.map((a) => a.body)).toEqual(callers);
  expect(w.init?.caller).toBe("unknown");
});
