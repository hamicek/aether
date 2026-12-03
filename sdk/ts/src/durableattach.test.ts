import { test, expect, beforeAll, afterAll } from "bun:test";
import { join } from "path";
import { connect, type NatsConnection } from "nats";
import { encode } from "./envelope";
import { subjects } from "./subjects";

// A durable thrall whose consumer cannot be reached - here a bus without JetStream - logs it and
// carries on, as a Go thrall does: no unhandled rejection ends the process, and a later drain still
// exits cleanly. Each behaviour runs as a process of its own, since a drain ends it with
// process.exit. They spawn `nats-server` if present and skip otherwise; CI installs it.

type Proc = ReturnType<typeof Bun.spawn>;

const serverBin = Bun.which("nats-server");
const hasServer = serverBin !== null;
const sdk = join(import.meta.dir, "index.ts");

let server: Proc | undefined;
let nc: NatsConnection | undefined;
let url = "";

beforeAll(async () => {
  if (!hasServer) return;
  const port = 19000 + Math.floor(Math.random() * 1000);
  server = Bun.spawn([serverBin!, "-a", "127.0.0.1", "-p", String(port)], { stdout: "ignore", stderr: "ignore" });
  url = `nats://127.0.0.1:${port}`;
  for (let i = 0; i < 50; i++) {
    try {
      nc = await connect({ servers: url });
      return;
    } catch {
      await Bun.sleep(100);
    }
  }
  throw new Error("nats-server did not start");
});

afterAll(async () => {
  if (nc) await nc.close();
  server?.kill();
});

// The three behaviours, each defined as small as it can be and started durable.
const behaviours: Record<string, string> = {
  thrall: `import { start } from ${JSON.stringify(sdk)};
    await start({ name: process.env.AETHER_NAME, init: () => 0, handleCast: { work: (_p, s) => s } });`,
  fsm: `import { startFSM } from ${JSON.stringify(sdk)};
    await startFSM({ name: process.env.AETHER_NAME, initial: "idle", init: () => 0, states: { idle: { on: {} } } });`,
  event: `import { startEvent } from ${JSON.stringify(sdk)};
    await startEvent({ name: process.env.AETHER_NAME, handlers: { h: { handleEvent: (_e, s) => s } } });`,
};

for (const [behaviour, source] of Object.entries(behaviours)) {
  test(`${behaviour}: a durable consumer that cannot be reached is logged, and a drain still exits cleanly`, async () => {
    if (!hasServer) return;
    const name = `unreachable-${behaviour}`;
    const beats = nc!.subscribe(subjects.hb(name), { max: 1 });
    const proc = Bun.spawn(["bun", "--eval", source], {
      env: {
        ...(process.env as Record<string, string>),
        AETHER_NATS_URL: url,
        AETHER_APP: "ae",
        AETHER_NAME: name,
        AETHER_DURABLE: "1",
        AETHER_LOG_FORMAT: "json",
        AETHER_LOG_LEVEL: "error",
      },
      stdout: "ignore",
      stderr: "pipe",
    });
    for await (const _ of beats) break; // it is up
    // Room for the attach to fail: an unhandled rejection would have ended the process by now.
    await Bun.sleep(500);
    expect(proc.exitCode).toBeNull();

    nc!.publish(subjects.ctl(name), encode({ v: 1, kind: "ctl", op: "drain" }));
    expect(await proc.exited).toBe(0);
    const logged = (await new Response(proc.stderr as ReadableStream).text())
      .split("\n")
      .filter(Boolean)
      .map((line) => JSON.parse(line) as { msg: string });
    expect(logged.map((l) => l.msg)).toContain("the durable consumer cannot be reached; no durable casts are read until a restart");
  }, 20_000);
}
