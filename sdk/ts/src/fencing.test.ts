import { test, expect, beforeAll, afterAll, describe, spyOn } from "bun:test";
import { connect, type NatsConnection } from "nats";
import {
  startFencing,
  startLordLivenessFencing,
  fenceConfigFromEnv,
  lordFenceConfigFromEnv,
  LORD_FENCE_OPTIONS,
  type FenceConfig,
  type FenceOptions,
} from "./fencing";
import { type Logger } from "./log";

type Proc = ReturnType<typeof Bun.spawn>;

// These tests need a real JetStream server; they spawn `nats-server` if present and skip
// otherwise (so CI without the binary stays green).
const serverBin = Bun.which("nats-server");
const hasServer = serverBin !== null;

let proc: Proc | undefined;
let nc: NatsConnection | undefined;
let url = "";
const bucket = "aether_singletons";

// fast lease/interval so the tests do not wait the real 3s TTL.
const opts = { leaseMs: 500, intervalMs: 100 };

const silentLog: Logger = {
  debug() {},
  info() {},
  warn() {},
  error() {},
  with() {
    return silentLog;
  },
};

const encoder = new TextEncoder();

async function startServer(): Promise<{ proc: Proc; url: string }> {
  const port = 15000 + Math.floor(Math.random() * 1000);
  const dir = `/tmp/aether-fence-test-${port}`;
  const p = Bun.spawn([serverBin!, "-js", "-a", "127.0.0.1", "-p", String(port), "-sd", dir], {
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

// putRecord writes a lock record (as internal/singleton does) with the given epoch.
async function putRecord(conn: NatsConnection, key: string, epoch: number): Promise<void> {
  const kv = await conn.jetstream().views.kv(bucket, { history: 1 });
  await kv.put(key, encoder.encode(JSON.stringify({ holder: "lord-a", ts: Date.now(), epoch })));
}

function waitLost(): { promise: Promise<string>; onLost: (r: string) => void } {
  let resolve!: (r: string) => void;
  const promise = new Promise<string>((r) => (resolve = r));
  return { promise, onLost: resolve };
}

beforeAll(async () => {
  if (!hasServer) return;
  const started = await startServer();
  proc = started.proc;
  url = started.url;
  nc = await connect({ servers: url });
});

afterAll(async () => {
  await nc?.close();
  proc?.kill();
});

test("fenceConfigFromEnv reads the injected token", () => {
  process.env.AETHER_SINGLETON_BUCKET = "aether_singletons";
  process.env.AETHER_SINGLETON_KEY = "svc";
  process.env.AETHER_SINGLETON_EPOCH = "7";
  expect(fenceConfigFromEnv()).toEqual({ bucket: "aether_singletons", key: "svc", epoch: 7 });

  delete process.env.AETHER_SINGLETON_EPOCH;
  expect(fenceConfigFromEnv()).toBeNull();
  delete process.env.AETHER_SINGLETON_BUCKET;
  delete process.env.AETHER_SINGLETON_KEY;
});

test("ctx.singletonEpoch expression: epoch from env, 0 without", () => {
  // This is exactly what the ctx literals set for ctx.singletonEpoch.
  expect(fenceConfigFromEnv()?.epoch ?? 0).toBe(0);

  process.env.AETHER_SINGLETON_BUCKET = "aether_singletons";
  process.env.AETHER_SINGLETON_KEY = "svc";
  process.env.AETHER_SINGLETON_EPOCH = "7";
  expect(fenceConfigFromEnv()?.epoch ?? 0).toBe(7);

  delete process.env.AETHER_SINGLETON_BUCKET;
  delete process.env.AETHER_SINGLETON_KEY;
  delete process.env.AETHER_SINGLETON_EPOCH;
});

test("lordFenceConfigFromEnv reads the injected lord-liveness token", () => {
  expect(lordFenceConfigFromEnv()).toBeNull(); // no env -> a thrall outside a lord, no fencing

  process.env.AETHER_LORD_BUCKET = "aether_lords";
  process.env.AETHER_LORD_KEY = "demo";
  process.env.AETHER_LORD_EPOCH = "12";
  expect(lordFenceConfigFromEnv()).toEqual({ bucket: "aether_lords", key: "demo", epoch: 12 });

  delete process.env.AETHER_LORD_BUCKET;
  delete process.env.AETHER_LORD_KEY;
  delete process.env.AETHER_LORD_EPOCH;
});

test.skipIf(!hasServer)("fencing stays while the epoch holds", async () => {
  const key = "hold";
  await putRecord(nc!, key, 1);
  const cfg: FenceConfig = { bucket, key, epoch: 1 };
  let fired = "";
  const { stop } = await startFencing(nc!, cfg, "singleton fencing", silentLog, (r) => (fired = r), opts);
  await Bun.sleep(opts.leaseMs + 3 * opts.intervalMs);
  stop();
  expect(fired).toBe("");
});

test.skipIf(!hasServer)("fencing fires on an epoch takeover", async () => {
  const key = "takeover";
  await putRecord(nc!, key, 1);
  const cfg: FenceConfig = { bucket, key, epoch: 1 };
  const { promise, onLost } = waitLost();
  await startFencing(nc!, cfg, "singleton fencing", silentLog, onLost, opts);
  await putRecord(nc!, key, 2); // a successor stamps a new epoch
  const reason = await Promise.race([promise, Bun.sleep(2000).then(() => "TIMEOUT")]);
  expect(reason).not.toBe("TIMEOUT");
});

test.skipIf(!hasServer)("fencing fires when the key is gone", async () => {
  const key = "purge";
  await putRecord(nc!, key, 1);
  const cfg: FenceConfig = { bucket, key, epoch: 1 };
  const { promise, onLost } = waitLost();
  await startFencing(nc!, cfg, "singleton fencing", silentLog, onLost, opts);
  const kv = await nc!.jetstream().views.kv(bucket, { history: 1 });
  await kv.purge(key);
  const reason = await Promise.race([promise, Bun.sleep(2000).then(() => "TIMEOUT")]);
  expect(reason).not.toBe("TIMEOUT");
});

test.skipIf(!hasServer)("fencing fires only after the lease when the bus is unreachable", async () => {
  const key = "unreachable";
  // A dedicated connection we can close without disturbing the shared one.
  const own = await connect({ servers: url });
  await putRecord(own, key, 1);
  const cfg: FenceConfig = { bucket, key, epoch: 1 };
  let firedAt = 0;
  const start = Date.now();
  await startFencing(own, cfg, "singleton fencing", silentLog, () => (firedAt = Date.now() - start), opts);

  await own.close(); // KV can no longer be verified

  // Must not fire before the lease elapses.
  await Bun.sleep(opts.leaseMs - opts.intervalMs);
  expect(firedAt).toBe(0);

  // Must fire once the lease has elapsed.
  await Bun.sleep(opts.leaseMs + 3 * opts.intervalMs);
  expect(firedAt).toBeGreaterThanOrEqual(opts.leaseMs);
});

test.skipIf(!hasServer)("a thrall survives an expired lease its lord renews", async () => {
  const key = "expired";
  await putRecord(nc!, key, 1);
  const cfg: FenceConfig = { bucket, key, epoch: 1 };
  const kv = await nc!.jetstream().views.kv(bucket, { history: 1 });
  let fired = "";
  const lordOpts = { ...LORD_FENCE_OPTIONS, leaseMs: 1200, intervalMs: 400 };
  const { stop } = await startFencing(nc!, cfg, "lord-liveness fencing", silentLog, (r) => (fired = r), lordOpts);
  await kv.purge(key); // gone when the first read comes, back before the second one
  await Bun.sleep(1.5 * lordOpts.intervalMs);
  await putRecord(nc!, key, 1);
  await Bun.sleep(3 * lordOpts.intervalMs);
  stop();
  expect(fired).toBe("");
});

// The policy itself needs no server: the reads are scripted, the last one repeats.
describe("fencing policy", () => {
  type Read = () => Promise<{ value: Uint8Array } | null>;
  const holding = (epoch: number): Read => async () => ({ value: encoder.encode(JSON.stringify({ epoch })) });
  const held = holding(1);
  const superseded = holding(2);
  const missing: Read = async () => null;
  const failed: Read = () => Promise.reject(new Error("unreachable"));
  const failedAfter = (ms: number): Read => () => Bun.sleep(ms).then(failed);
  const hung: Read = () => new Promise(() => {});

  function scripted(reads: Read[]): { conn: NatsConnection; count: () => number } {
    let n = 0;
    const kv = { get: () => reads[Math.min(n++, reads.length - 1)]!() };
    const conn = { jetstream: () => ({ views: { kv: async () => kv } }) } as unknown as NatsConnection;
    return { conn, count: () => n };
  }

  const strict: FenceOptions = { leaseMs: 100, intervalMs: 20 };
  const patient: FenceOptions = { ...strict, recheck: true, readTimeoutMs: 60 };

  // run watches the scripted reads for a second and says why the token was given up ("" when it was
  // not) and after how many reads.
  async function run(opts: FenceOptions, ...reads: Read[]): Promise<{ reason: string; reads: number }> {
    const { conn, count } = scripted(reads);
    let reason = "";
    const { stop } = await startFencing(conn, { bucket, key: "k", epoch: 1 }, "test", silentLog, (r) => (reason = r), opts);
    for (let i = 0; i < 50 && reason === ""; i++) await Bun.sleep(20);
    stop();
    return { reason, reads: count() };
  }

  test.concurrent("a key that comes back is no loss", async () => {
    expect((await run(patient, held, missing, held)).reason).toBe("");
  });
  test.concurrent("a key that stays away is a loss on the second read", async () => {
    expect(await run(patient, held, missing)).toEqual({ reason: "test lost (key gone)", reads: 3 });
  });
  test.concurrent("a failed read is no first miss", async () => {
    expect((await run(patient, held, failed, missing, held)).reason).toBe("");
  });
  test.concurrent("a superseded epoch is final at once", async () => {
    expect(await run(patient, held, superseded)).toEqual({ reason: "test lost (epoch superseded)", reads: 2 });
    expect(await run(patient, missing, superseded)).toEqual({ reason: "test lost (epoch superseded)", reads: 2 });
  });
  test.concurrent("one failure past the lease is no loss", async () => {
    const opts = { ...patient, readTimeoutMs: undefined };
    expect((await run(opts, held, failedAfter(200), held)).reason).toBe("");
  });
  test.concurrent("failures past the lease are a loss", async () => {
    expect((await run(patient, failed)).reason).toBe("test unverifiable for over 100ms: Error: unreachable");
  });
  test.concurrent("reads without an answer are cut short", async () => {
    expect((await run(patient, hung)).reason).toBe("test unverifiable for over 100ms: Error: no answer within 60ms");
  });
  test.concurrent("without the recheck the first miss and the first late failure are a loss", async () => {
    expect(await run(strict, held, missing, held)).toEqual({ reason: "test lost (key gone)", reads: 2 });
    expect((await run(strict, held, failedAfter(200), held)).reason).toBe(
      "test unverifiable for over 100ms: Error: unreachable",
    );
  });

  test("a thrall watches its lord with the recheck", async () => {
    process.env.AETHER_LORD_BUCKET = "aether_lords";
    process.env.AETHER_LORD_KEY = "demo";
    process.env.AETHER_LORD_EPOCH = "1";
    const exit = spyOn(process, "exit").mockImplementation((() => {}) as never);
    try {
      const { conn, count } = scripted([missing, held]);
      await startLordLivenessFencing(conn, "t", silentLog);
      while (count() < 2) await Bun.sleep(50);
      await Bun.sleep(50);
      expect(exit).not.toHaveBeenCalled();
    } finally {
      exit.mockRestore();
      delete process.env.AETHER_LORD_BUCKET;
      delete process.env.AETHER_LORD_KEY;
      delete process.env.AETHER_LORD_EPOCH;
    }
  });
});
