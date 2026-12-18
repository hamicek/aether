import { test, expect, beforeAll, afterAll } from "bun:test";
import { mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { connect as dial, createServer, type AddressInfo, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { connect, Events, millis, type NatsConnection, RetentionPolicy, StorageType } from "nats";
import { subjects } from "./subjects";
import { rebuild, appendEvent, replayEventLog, DuplicateAppendError, ReplayIncompleteError } from "./rebuild";
import type { Ctx } from "./thrall";

type Proc = ReturnType<typeof Bun.spawn>;
type Server = { proc: Proc; url: string; dir: string };

// These tests need a real JetStream server; they spawn `nats-server` if present and skip
// otherwise (so CI without the binary stays green).
const serverBin = Bun.which("nats-server");
const hasServer = serverBin !== null;

// Every server a test started, so afterAll stops the ones a failed or timed-out test left
// running (or frozen with SIGSTOP).
const servers = new Set<Server>();
let nc: NatsConnection | undefined;
const app = "es";

// startServer runs a nats-server of its own on a port the server picks itself (-p -1), so it
// cannot collide with another server, and reads the port back from the ports file the server
// writes for its own pid: the URL returned is certainly this process. config is added to its
// configuration file.
async function startServer(config = ""): Promise<Server> {
  const dir = mkdtempSync(join(tmpdir(), "aether-js-test-"));
  const configFile = join(dir, "nats.conf");
  writeFileSync(configFile, config);
  const proc = Bun.spawn([serverBin!, "-c", configFile, "-js", "-a", "127.0.0.1", "-p", "-1", "-sd", dir, "--ports_file_dir", dir], {
    stdout: "ignore",
    stderr: "ignore",
  });
  const server: Server = { proc, url: "", dir };
  servers.add(server);
  const portsFile = `_${proc.pid}.ports`;
  for (let i = 0; i < 50; i++) {
    const name = readdirSync(dir).find((f) => f.endsWith(portsFile));
    if (name) {
      const ports = JSON.parse(readFileSync(join(dir, name), "utf8")) as { nats: string[] };
      server.url = ports.nats[0];
      try {
        const c = await connect({ servers: server.url });
        await c.close();
        return server;
      } catch {
        // listening is announced before it accepts; retry below
      }
    }
    await Bun.sleep(100);
  }
  await stopServer(server);
  throw new Error("nats-server did not start");
}

// stopServer kills the server even when it is frozen (SIGKILL needs no SIGCONT) and removes its
// storage directory.
async function stopServer(server: Server): Promise<void> {
  servers.delete(server);
  server.proc.kill("SIGKILL");
  await server.proc.exited;
  rmSync(server.dir, { recursive: true, force: true });
}

// provisions the retention event log stream for `name` (as the lord would).
async function provision(name: string, conn: NatsConnection = nc!): Promise<void> {
  const jsm = await conn.jetstreamManager();
  await jsm.streams.add({
    name: subjects.eventLogStream(app, name),
    subjects: [subjects.eventLog(app, name)],
    retention: RetentionPolicy.Limits,
    storage: StorageType.Memory,
  });
}

function ctxFor(name: string, conn: NatsConnection = nc!): Ctx {
  return { nats: conn, app, name } as unknown as Ctx;
}

// appendNumbered appends events { n: 1 } to { n: count }, each padded to about padBytes.
async function appendNumbered(name: string, count: number, padBytes = 0, conn: NatsConnection = nc!): Promise<void> {
  const pad = "x".repeat(padBytes);
  for (let n = 1; n <= count; n++) await appendEvent(conn, app, name, { n, pad });
}

const eventNumber = (event: unknown): number => (event as { n: number }).n;

const oneTo = (count: number): number[] => Array.from({ length: count }, (_, i) => i + 1);

// takeFromReplay pulls count events from the replay consumer of the log in place of the replay: the
// consumer has delivered them, and the replay never gets them, as when a connection breaks.
async function takeFromReplay(name: string, count: number): Promise<void> {
  const stream = subjects.eventLogStream(app, name);
  const [{ name: consumer }] = await (await nc!.jetstreamManager()).consumers.list(stream).next();
  const taken = await (await nc!.jetstream().consumers.get(stream, consumer)).fetch({ max_messages: count, expires: 2000 });
  let got = 0;
  for await (const _ of taken) got++;
  expect(got).toBe(count);
}

// startCuttingProxy forwards connections to the server at url. Once armed, it breaks the connection
// that receives the given number of bytes from the server: those on the way at that moment are lost,
// and the client connects again. One arming breaks one connection.
async function startCuttingProxy(url: string): Promise<{ url: string; arm(bytes: number): void; cuts(): number; stop(): void }> {
  const target = new URL(url);
  let left = Infinity;
  let cuts = 0;
  const open = new Set<Socket>();
  const proxy = createServer((client) => {
    const server = dial(Number(target.port), target.hostname);
    const end = () => [client, server].forEach((s) => void (s.destroy(), open.delete(s)));
    for (const s of [client, server]) open.add(s.on("error", end).on("close", end));
    client.on("data", (data) => void server.write(data));
    server.on("data", (data) => {
      left -= data.length;
      if (left > 0) return void client.write(data);
      left = Infinity;
      cuts++;
      end();
    });
  });
  await new Promise<void>((listening) => proxy.listen(0, "127.0.0.1", listening));
  return {
    url: `nats://127.0.0.1:${(proxy.address() as AddressInfo).port}`,
    arm: (bytes) => void (left = bytes),
    cuts: () => cuts,
    stop: () => {
      proxy.close();
      open.forEach((s) => s.destroy());
    },
  };
}

// countDisconnects counts how often conn loses its server from now on.
function countDisconnects(conn: NatsConnection): () => number {
  let disconnects = 0;
  void (async () => {
    for await (const status of conn.status()) if (status.type === Events.Disconnect) disconnects++;
  })();
  return () => disconnects;
}

beforeAll(async () => {
  if (!hasServer) return;
  const shared = await startServer();
  nc = await connect({ servers: shared.url });
});

afterAll(async () => {
  await nc?.close();
  await Promise.all([...servers].map(stopServer));
});

test.skipIf(!hasServer)("rebuild of an empty log returns initial", async () => {
  await provision("empty");
  const got = await rebuild(ctxFor("empty"), 7, () => 0);
  expect(got).toBe(7);
});

test.skipIf(!hasServer)("append then rebuild reconstructs state", async () => {
  await provision("acct");
  for (const delta of [10, 5, 3]) {
    await appendEvent(nc!, app, "acct", { delta });
  }
  const got = await rebuild(ctxFor("acct"), 0, (event, balance: number) => balance + (event as { delta: number }).delta);
  expect(got).toBe(18);
});

test.skipIf(!hasServer)("rebuild preserves append order", async () => {
  await provision("seq");
  for (let i = 0; i < 5; i++) {
    await appendEvent(nc!, app, "seq", { n: i });
  }
  const got = await rebuild(ctxFor("seq"), [] as number[], (event, acc: number[]) => [...acc, (event as { n: number }).n]);
  expect(got).toEqual([0, 1, 2, 3, 4]);
});

test.skipIf(!hasServer)("append with a dedup key deduplicates within the duplicate window", async () => {
  const jsm = await nc!.jetstreamManager();
  await jsm.streams.add({
    name: subjects.eventLogStream(app, "dedup"),
    subjects: [subjects.eventLog(app, "dedup")],
    retention: RetentionPolicy.Limits,
    storage: StorageType.Memory,
    duplicate_window: 60 * 1_000_000_000, // 60s in ns, as the lord provisions explicitly
  });
  // Same key twice -> one record; a different key -> a second record.
  await appendEvent(nc!, app, "dedup", { delta: 10 }, { dedupKey: "cmd-1" });
  await appendEvent(nc!, app, "dedup", { delta: 10 }, { dedupKey: "cmd-1" });
  await appendEvent(nc!, app, "dedup", { delta: 20 }, { dedupKey: "cmd-2" });
  const info = await jsm.streams.info(subjects.eventLogStream(app, "dedup"));
  expect(info.state.messages).toBe(2);
});

test.skipIf(!hasServer)("rebuild of a bounded (purged) log folds only the retained tail, fast", async () => {
  const jsm = await nc!.jetstreamManager();
  await jsm.streams.add({
    name: subjects.eventLogStream(app, "bounded"),
    subjects: [subjects.eventLog(app, "bounded")],
    retention: RetentionPolicy.Limits,
    storage: StorageType.Memory,
    max_msgs: 2, // keep only the last 2 events
  });
  for (let n = 1; n <= 5; n++) {
    await appendEvent(nc!, app, "bounded", { n });
  }
  const start = Date.now();
  const got = await rebuild(ctxFor("bounded"), [] as number[], (event, acc: number[]) => [...acc, (event as { n: number }).n]);
  expect(got).toEqual([4, 5]);
  expect(Date.now() - start).toBeLessThan(3000); // must not hang on the fetch/consume wait
});

test.skipIf(!hasServer)("append with rejectDuplicate rejects a duplicate and the log keeps the first", async () => {
  const jsm = await nc!.jetstreamManager();
  await jsm.streams.add({
    name: subjects.eventLogStream(app, "strict"),
    subjects: [subjects.eventLog(app, "strict")],
    retention: RetentionPolicy.Limits,
    storage: StorageType.Memory,
    duplicate_window: 60 * 1_000_000_000,
  });
  await appendEvent(nc!, app, "strict", { delta: 10 }, { dedupKey: "cmd-1", rejectDuplicate: true });
  const dup = appendEvent(nc!, app, "strict", { delta: 99 }, { dedupKey: "cmd-1", rejectDuplicate: true });
  await expect(dup).rejects.toBeInstanceOf(DuplicateAppendError);
  await expect(dup).rejects.toMatchObject({ dedupKey: "cmd-1" });
  // Without the option a duplicate still resolves (the command-key pattern relies on it).
  await appendEvent(nc!, app, "strict", { delta: 99 }, { dedupKey: "cmd-1" });
  // A new key is not a duplicate, with or without the option.
  await appendEvent(nc!, app, "strict", { delta: 5 }, { dedupKey: "cmd-2", rejectDuplicate: true });

  const info = await jsm.streams.info(subjects.eventLogStream(app, "strict"));
  expect(info.state.messages).toBe(2);
  const got = await rebuild(ctxFor("strict"), 0, (event, sum: number) => sum + (event as { delta: number }).delta);
  expect(got).toBe(15);
});

// A deleted message must not stall the replay: the consumer skips it, and when it is the tail
// the replay has to end on the last remaining message instead of waiting for the old last_seq.
// Each test has its own timeout so a regression fails instead of hanging the suite.
test.skipIf(!hasServer)(
  "rebuild of a log with a deleted last message folds the rest and ends at once",
  async () => {
    await provision("deltail");
    for (let n = 1; n <= 5; n++) {
      await appendEvent(nc!, app, "deltail", { n });
    }
    const jsm = await nc!.jetstreamManager();
    await jsm.streams.deleteMessage(subjects.eventLogStream(app, "deltail"), 5);
    const start = Date.now();
    const got = await rebuild(ctxFor("deltail"), [] as number[], (event, acc: number[]) => [...acc, (event as { n: number }).n]);
    expect(got).toEqual([1, 2, 3, 4]);
    expect(Date.now() - start).toBeLessThan(2000);
  },
  10_000,
);

test.skipIf(!hasServer)(
  "rebuild of a log with a deleted middle message folds the rest and ends at once",
  async () => {
    await provision("delmid");
    for (let n = 1; n <= 5; n++) {
      await appendEvent(nc!, app, "delmid", { n });
    }
    const jsm = await nc!.jetstreamManager();
    await jsm.streams.deleteMessage(subjects.eventLogStream(app, "delmid"), 3);
    const start = Date.now();
    const got = await rebuild(ctxFor("delmid"), [] as number[], (event, acc: number[]) => [...acc, (event as { n: number }).n]);
    expect(got).toEqual([1, 2, 4, 5]);
    expect(Date.now() - start).toBeLessThan(2000);
  },
  10_000,
);

test.skipIf(!hasServer)("rebuild of a log whose every message was purged returns initial", async () => {
  await provision("purged");
  for (let n = 1; n <= 3; n++) {
    await appendEvent(nc!, app, "purged", { n });
  }
  const jsm = await nc!.jetstreamManager();
  await jsm.streams.purge(subjects.eventLogStream(app, "purged"));
  const got = await rebuild(ctxFor("purged"), "initial", () => "folded");
  expect(got).toBe("initial");
});

// 600 events are more than one batch (512), so the replay still needs the consumer after the
// first event; the fold deletes it there, and the replay must fail rather than return the
// events folded so far as the whole log.
test.skipIf(!hasServer)(
  "rebuild whose replay consumer is deleted mid-replay rejects with ReplayIncompleteError",
  async () => {
    await provision("lost");
    for (let n = 1; n <= 600; n++) {
      await appendEvent(nc!, app, "lost", { n });
    }
    const stream = subjects.eventLogStream(app, "lost");
    const jsm = await nc!.jetstreamManager();
    let folded = 0;
    const replay = replayEventLog(
      ctxFor("lost"),
      0,
      async (_event, count: number) => {
        if (folded++ === 0) {
          for await (const ci of jsm.consumers.list(stream)) {
            await jsm.consumers.delete(stream, ci.name);
          }
        }
        return count + 1;
      },
      300,
    );
    const err = await replay.then(
      () => undefined,
      (e: unknown) => e,
    );
    expect(err).toBeInstanceOf(ReplayIncompleteError);
    const incomplete = err as ReplayIncompleteError;
    expect(incomplete.lastSeq).toBe(600);
    expect(incomplete.replayedSeq).toBeLessThan(600);
  },
  10_000,
);

// Delivery stops without the client being told (here the server process is
// frozen with SIGSTOP once the first event is folded, on a server of its own so the other tests
// are unaffected). The replay must give up after the idle timeout, which is the internal
// replayEventLog parameter, to keep the test short. The log is several batches long: one that
// arrived whole before the server freezes would end complete instead of stalling.
test.skipIf(!hasServer)(
  "rebuild whose delivery stalls rejects with ReplayIncompleteError after the idle timeout",
  async () => {
    const total = 2_000;
    const own = await startServer();
    const conn = await connect({ servers: own.url });
    let frozen = false;
    try {
      const jsm = await conn.jetstreamManager();
      await jsm.streams.add({
        name: subjects.eventLogStream(app, "stall"),
        subjects: [subjects.eventLog(app, "stall")],
        retention: RetentionPolicy.Limits,
        storage: StorageType.Memory,
      });
      for (let n = 1; n <= total; n++) {
        await appendEvent(conn, app, "stall", { n });
      }
      const ctx = { nats: conn, app, name: "stall" } as unknown as Ctx;
      const start = Date.now();
      const err = await replayEventLog(
        ctx,
        0,
        (_event, count: number) => {
          if (!frozen) {
            frozen = true;
            // process.kill, not proc.kill: some Bun releases silently drop SIGSTOP in the latter.
            process.kill(own.proc.pid, "SIGSTOP");
          }
          return count + 1;
        },
        300,
      ).then(
        () => undefined,
        (e: unknown) => e,
      );
      expect(err).toBeInstanceOf(ReplayIncompleteError);
      expect((err as ReplayIncompleteError).replayedSeq).toBeLessThan(total);
      expect((err as Error).message).toContain("no message for 300 ms");
      // The idle timeout, then the consumer check against the frozen server with the same budget.
      expect(Date.now() - start).toBeLessThan(3000);
    } finally {
      if (frozen) process.kill(own.proc.pid, "SIGCONT");
      await conn.close();
      await stopServer(own);
    }
  },
  10_000,
);

// The log is purged from inside the fold, on the first event of a log larger than one batch. The
// events already delivered still count the purged ones as pending, so the replay waits for more;
// after the idle timeout the replay consumer has nothing left to deliver, so the replay is
// complete with the batch that was delivered before the purge.
test.skipIf(!hasServer)(
  "rebuild of a log purged during the replay resolves with the events delivered before the purge",
  async () => {
    await provision("purgedmid");
    for (let n = 1; n <= 600; n++) {
      await appendEvent(nc!, app, "purgedmid", { n });
    }
    const jsm = await nc!.jetstreamManager();
    const stream = subjects.eventLogStream(app, "purgedmid");
    const folded: number[] = [];
    const start = Date.now();
    const got = await replayEventLog(
      ctxFor("purgedmid"),
      [] as number[],
      async (event, acc: number[]) => {
        if (folded.length === 0) await jsm.streams.purge(stream);
        const n = (event as { n: number }).n;
        folded.push(n);
        return [...acc, n];
      },
      300,
    );
    expect(got).toEqual(folded);
    expect(got.length).toBeGreaterThan(0);
    expect(got.length).toBeLessThan(600);
    expect(got).toEqual(Array.from({ length: got.length }, (_, i) => i + 1));
    expect(Date.now() - start).toBeLessThan(3000);
  },
  10_000,
);

// The state folded so far would lack the events that were on the way, and nothing would say so.
test.skipIf(!hasServer)(
  "rebuild over a connection that breaks rejects with ReplayIncompleteError, never with a hole in the state",
  async () => {
    const total = 3_000;
    await provision("cut");
    await appendNumbered("cut", total, 1_000);
    const proxy = await startCuttingProxy([...servers][0].url);
    const conn = await connect({ servers: proxy.url, reconnectTimeWait: 50 });
    try {
      const folded: number[] = [];
      proxy.arm(500_000);
      const err = await replayEventLog(ctxFor("cut", conn), 0, (event) => folded.push(eventNumber(event)), 1_000).then(
        () => undefined,
        (e: unknown) => e,
      );
      expect(proxy.cuts()).toBe(1);
      expect(err).toBeInstanceOf(ReplayIncompleteError);
      expect((err as Error).message).toContain("did not arrive");
      expect(folded.length).toBeLessThan(total);
      expect(folded).toEqual(oneTo(folded.length));
    } finally {
      await conn.close();
      proxy.stop();
    }
  },
  15_000,
);

// The server deletes a consumer from which nobody asks for events, and nobody does while a batch of 512
// is being folded.
test.skipIf(!hasServer)("rebuild keeps its consumer while a slow fold works through a batch", async () => {
  await provision("slowfold");
  await appendNumbered("slowfold", 1);
  let threshold = 0;
  await rebuild(ctxFor("slowfold"), 0, async () => {
    const [consumer] = await (await nc!.jetstreamManager()).consumers.list(subjects.eventLogStream(app, "slowfold")).next();
    threshold = millis(consumer!.config.inactive_threshold!);
    return 0;
  });
  expect(threshold / 512).toBeGreaterThan(500);
});

test.skipIf(!hasServer)("rebuild that misses events in the middle of the log says how many", async () => {
  await provision("missmid");
  await appendNumbered("missmid", 600);
  const folded: number[] = [];
  const replay = rebuild(ctxFor("missmid"), 0, async (event) => {
    if (folded.length === 0) await takeFromReplay("missmid", 7);
    return folded.push(eventNumber(event));
  });
  await expect(replay).rejects.toBeInstanceOf(ReplayIncompleteError);
  await expect(replay).rejects.toMatchObject({ replayedSeq: 512, lastSeq: 600 });
  await expect(replay).rejects.toThrow(": 7 delivered events did not arrive");
  expect(folded).toEqual(oneTo(512));
});

// No later event tells of the loss here; the replay learns of it from the consumer.
test.skipIf(!hasServer)("rebuild that misses the end of the log says how many events", async () => {
  await provision("missend");
  await appendNumbered("missend", 522); // a batch of 512, and 10 more
  let folded = 0;
  const replay = replayEventLog(
    ctxFor("missend"),
    0,
    async () => {
      if (folded++ === 0) await takeFromReplay("missend", 10);
      return folded;
    },
    300,
  );
  await expect(replay).rejects.toThrow("with 0 events still to deliver and 10 that did not arrive");
  expect(folded).toBe(512);
});

// Asked for 512 events at once, the server would have more to send than its max_pending while the
// first fold holds the client up, and would disconnect it.
test.skipIf(!hasServer)(
  "rebuild of a log with large events folds all of them over one connection",
  async () => {
    const total = 150;
    const conn = await connect({ servers: [...servers][0].url });
    const disconnects = countDisconnects(conn);
    try {
      await provision("large");
      await appendNumbered("large", total, 1_000_000);
      const folded = await rebuild(ctxFor("large", conn), [] as number[], (event, acc) => {
        if (acc.length === 0) Bun.sleepSync(500);
        return [...acc, eventNumber(event)];
      });
      expect(folded).toEqual(oneTo(total));
      expect(disconnects()).toBe(0);
    } finally {
      await conn.close();
      await (await nc!.jetstreamManager()).streams.delete(subjects.eventLogStream(app, "large"));
    }
  },
  30_000,
);

// Events of any size up to the server's limit have to get through, whatever the order in which they fill
// up a batch: when the next one does not fit into what is left of it, it must come in another.
test.skipIf(!hasServer)(
  "rebuild folds events of any size up to the largest the server takes",
  async () => {
    const MiB = 1024 * 1024;
    const maxPayload = 12 * MiB; // more than a replay asks for of smaller events
    const own = await startServer(`max_payload: ${maxPayload}`);
    const conn = await connect({ servers: own.url });
    const envelope = JSON.stringify({ n: 10, pad: "" }).length;
    const logs: Record<string, number[]> = {
      largest: Array.from({ length: 9 }, () => maxPayload - envelope),
      five: Array.from({ length: 12 }, () => 5 * MiB),
      three: Array.from({ length: 20 }, () => 3 * MiB),
      mixed: Array.from({ length: 24 }, (_, i) => [6 * MiB, 10, 3 * MiB, 11 * MiB][i % 4]!),
    };
    try {
      for (const [name, sizes] of Object.entries(logs)) {
        await provision(name, conn);
        for (const [i, size] of sizes.entries()) await appendEvent(conn, app, name, { n: i + 1, pad: "x".repeat(size) });
        const folded = await replayEventLog(ctxFor(name, conn), [] as number[], (event, acc) => [...acc, eventNumber(event)], 1_000);
        expect(folded).toEqual(oneTo(sizes.length));
        await (await conn.jetstreamManager()).streams.delete(subjects.eventLogStream(app, name));
      }
    } finally {
      await conn.close();
      await stopServer(own);
    }
  },
  30_000,
);

test.skipIf(!hasServer)("rebuild over a connection that closes for good rejects at once", async () => {
  await provision("closed");
  await appendNumbered("closed", 522); // a batch of 512, and 10 more
  const conn = await connect({ servers: [...servers][0].url });
  const start = Date.now();
  let folded = 0;
  const replay = rebuild(ctxFor("closed", conn), 0, async () => {
    if (folded === 0) {
      await takeFromReplay("closed", 10); // so that the replay waits for the rest
      setTimeout(() => void conn.close(), 200);
    }
    return ++folded;
  });
  await expect(replay).rejects.toBeInstanceOf(ReplayIncompleteError);
  await expect(replay).rejects.toThrow("the connection is closed");
  expect(folded).toBe(512);
  expect(Date.now() - start).toBeLessThan(2_000);
});
