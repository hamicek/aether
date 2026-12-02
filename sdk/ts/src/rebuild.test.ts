import { test, expect, beforeAll, afterAll } from "bun:test";
import { mkdtempSync, readdirSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { connect, type NatsConnection, RetentionPolicy, StorageType } from "nats";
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
// writes for its own pid: the URL returned is certainly this process.
async function startServer(): Promise<Server> {
  const dir = mkdtempSync(join(tmpdir(), "aether-js-test-"));
  const proc = Bun.spawn([serverBin!, "-js", "-a", "127.0.0.1", "-p", "-1", "-sd", dir, "--ports_file_dir", dir], {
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
async function provision(name: string): Promise<void> {
  const jsm = await nc!.jetstreamManager();
  await jsm.streams.add({
    name: subjects.eventLogStream(app, name),
    subjects: [subjects.eventLog(app, name)],
    retention: RetentionPolicy.Limits,
    storage: StorageType.Memory,
  });
}

function ctxFor(name: string): Ctx {
  return { nats: nc, app, name } as unknown as Ctx;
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

// 300 events are more than one pull (256), so the replay still needs the consumer after the
// first event; the fold deletes it there, and the replay must fail rather than return the
// events folded so far as the whole log. Servers that do not report the deleted consumer to
// consume() leave it to the idle watchdog, so the test uses a short idle timeout.
test.skipIf(!hasServer)(
  "rebuild whose replay consumer is deleted mid-replay rejects with ReplayIncompleteError",
  async () => {
    await provision("lost");
    for (let n = 1; n <= 300; n++) {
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
    expect(incomplete.lastSeq).toBe(300);
    expect(incomplete.replayedSeq).toBeLessThan(300);
  },
  10_000,
);

// The watchdog: delivery stops without the client being told (here the server process is
// frozen with SIGSTOP once the first event is folded, on a server of its own so the other tests
// are unaffected). consume() alone would wait forever; the replay must give up after the idle
// timeout. The timeout is the internal replayEventLog parameter, to keep the test short. The
// log is several pulls long: consume() pulls ahead of the fold, and a log it could receive
// whole before the server freezes would end complete instead of stalling.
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

// The log is purged from inside the fold, on the first event of a log larger than one pull. The
// events already delivered still count the purged ones as pending, so the replay waits for more;
// after the idle timeout the replay consumer has nothing left to deliver, so the replay is
// complete with what was delivered before the purge. How many events that is depends on how far
// consume() had pulled ahead, so the test checks the result is exactly what was folded.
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
