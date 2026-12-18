// The identity probe, TypeScript flavour. See README.md in this directory.
import { spawnSync } from "child_process";
import {
  NotAllowedError,
  defThrall,
  rebuild,
  refuse,
  start,
  startEvent,
  startFSM,
  type Ctx,
  type SpawnSpec,
} from "../../sdk/ts/src/index";

type Notes = string[];

interface Send {
  target: string;
  op: string;
  idem?: string;
}

interface Raw {
  subject: string;
  reply?: string;
  data?: string;
}

// The manifest's way of writing what SpawnSpec says in camel case.
interface WireSpec {
  name: string;
  cmd?: string;
  restart?: SpawnSpec["restart"];
  event_log?: boolean;
  event_log_use?: SpawnSpec["eventLogUse"];
  calls?: string[];
  grants?: string[];
}

const timeoutMs = 2000;
const bytes = (s: string | undefined) => new TextEncoder().encode(s ?? "");

// What the server has refused so far, as the connection reports it.
const refusals: string[] = [];

function watchRefusals(ctx: Ctx): Notes {
  void (async () => {
    for await (const s of ctx.nats.status()) if (s.type === "error") refusals.push(String(s.data));
  })();
  return [];
}

// serverVerdict sends something, waits for the server to have dealt with it and returns its refusal.
async function serverVerdict(ctx: Ctx, send: () => void): Promise<string> {
  const before = refusals.length;
  send();
  await ctx.nats.flush();
  await Bun.sleep(20); // the status iterator hands a refusal over in a turn of its own
  return refusals.length > before ? refusals.at(-1)!.replace("PERMISSIONS_VIOLATION", "permissions violation") : "accepted";
}

// allowed runs send and turns the SDK's refusal into one the test can read.
async function allowed<T>(send: () => Promise<T>): Promise<T> {
  try {
    return await send();
  } catch (err) {
    if (err instanceof NotAllowedError) refuse("not_allowed", err.message);
    throw err;
  }
}

const genServer = defThrall<Notes>({
  name: "", // taken from AETHER_NAME
  idempotent: true,
  init: watchRefusals,
  handleCall: {
    whoami: (_p, s, ctx) => [String(ctx.caller), s],
    order: (_p, s, ctx) => [`done for ${ctx.caller}`, [...s, `order from ${ctx.caller}`]],
    notes: (_p, s) => [s, s],
    call: async (p, s, ctx) => {
      const c = p as Send;
      return [await allowed(() => ctx.call(c.target, c.op, null, { timeoutMs, idempotencyKey: c.idem })), s];
    },
    cast: (p, s, ctx) => {
      const c = p as Send;
      ctx.cast(c.target, c.op, null);
      return [null, s];
    },
    cast_confirmed: async (p, s, ctx) => {
      const c = p as Send;
      await ctx.castConfirmed(c.target, c.op, null, { timeoutMs, idempotencyKey: c.idem });
      return [null, s];
    },
    raw: async (p, s, ctx) => {
      const r = p as Raw;
      return [await serverVerdict(ctx, () => ctx.nats.publish(r.subject, bytes(r.data), r.reply ? { reply: r.reply } : {})), s];
    },
    listen: async (p, s, ctx) => {
      return [await serverVerdict(ctx, () => void ctx.nats.subscribe(p as string, { callback: () => {} })), s];
    },
    append: async (p, s, ctx) => [await ctx.append(p), s],
    kvput: async (p, s, ctx) => {
      const kv = await ctx.nats.jetstream({ checkAPI: false }).views.kv("own");
      await kv.put("k", JSON.stringify(p));
      return [null, s];
    },
    spawn: async (p, s, ctx) => {
      const { event_log, event_log_use, ...spec } = p as WireSpec;
      try {
        return [await ctx.startChild({ ...spec, eventLog: event_log, eventLogUse: event_log_use }, { timeoutMs }), s];
      } catch (err) {
        return refuse("spawn", String(err));
      }
    },
    stop: async (p, s, ctx) => [await ctx.stopChild(p as string, { timeoutMs: 2 * timeoutMs }), s],
    replay: async (_p, s, ctx) => [await allowed(() => rebuild(ctx, 0, (_event, n) => n + 1)), s],
    // Without env the older versions of Bun hand down what the process started with (see takeIdentity).
    keyInChild: (_p, s) => [spawnSync("env", { env: process.env }).stdout.toString().includes("AETHER_NATS_NKEY="), s],
    epoch: (_p, s, ctx) => [ctx.singletonEpoch, s],
  },
  handleCast: {
    note: (_p, s, ctx) => [...s, `note from ${ctx.caller}`],
    report: (p, s) => [...s, p as string],
    die: () => process.exit(1),
  },
});

switch (process.env.PROBE_KIND) {
  case "fsm":
    await startFSM<Notes>({
      name: "",
      initial: "on",
      init: () => [],
      states: {
        on: {
          on: {
            whoami: { fn: (_ev, data, ctx) => ({ data, reply: String(ctx.caller) }) },
            note: { fn: (_ev, data, ctx) => ({ data: [...data, `note from ${ctx.caller}`] }) },
            notes: { fn: (_ev, data) => ({ data, reply: data }) },
          },
        },
      },
    });
    break;
  case "event":
    // An event manager answers no calls, so it reports whom it heard to the thrall "log".
    await startEvent({
      name: "",
      handlers: {
        reporter: { handleEvent: (_ev, s, ctx) => (ctx.cast("log", "report", `${ctx.name} heard ${ctx.caller}`), s) },
      },
    });
    break;
  default:
    await start(genServer);
}
