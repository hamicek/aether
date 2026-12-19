import { readFileSync } from "fs";
import {
  connect,
  nkeyAuthenticator,
  type ConnectionOptions,
  type JetStreamClient,
  type JetStreamManager,
  type NatsConnection,
} from "nats";
import { bindIdentity, identified, ownerOf, takeIdentity, type Account, type OwnIdentity } from "./identity";
import { newLogger } from "./log";
import { newSecret } from "./request";
import { stateAPI } from "./subjects";

// Env = the environment injected by the lord when spawning a thrall. caFile and
// nkeySeed are present only when the bus is secured, identity only when identities are on.
export interface Env {
  natsUrl: string;
  app: string;
  name: string;
  caFile?: string;
  nkeySeed?: string;
  identity?: OwnIdentity;
}

// readEnv takes the keys of the thrall's identity out of process.env, so it finds them only once.
export function readEnv(): Env {
  const natsUrl = process.env.AETHER_NATS_URL;
  const app = process.env.AETHER_APP;
  const name = process.env.AETHER_NAME;
  if (!natsUrl || !app) {
    throw new Error(
      "missing AETHER_NATS_URL / AETHER_APP - a thrall is started via `aether up`",
    );
  }
  return {
    natsUrl,
    app,
    name: name ?? "",
    caFile: process.env.AETHER_NATS_CA || undefined,
    nkeySeed: process.env.AETHER_NATS_NKEY_SEED || undefined,
    identity: takeIdentity(),
  };
}

// connectOptions builds the NATS connect options: the server and name plus, when the
// bus is secured, the TLS CA and an nkey authenticator. The seed is read lazily (at
// connect time) so this stays a pure mapping with no file I/O. Absent fields leave
// the options unsecured, exactly as before. A thrall with an identity signs in to the account with
// the key the lord gave it and receives every reply in inboxes of its own.
export function connectOptions(env: Env, account: Account = "bus"): ConnectionOptions {
  const opts: ConnectionOptions = { servers: env.natsUrl, name: env.name };
  if (env.caFile) {
    opts.tls = { caFile: env.caFile };
  }
  if (env.identity) {
    opts.authenticator = env.identity.authenticator(account);
    // The names the library gives to inboxes can be computed from one another, and any thrall may publish
    // into them, so a part they all share is secret. The target of a confirmed cast can see it (DESIGN §11b),
    // so a fetch has a secret of its own (pull.ts).
    opts.inboxPrefix = `${identified.inbox(env.identity.name)}.${newSecret()}`;
  } else if (env.nkeySeed) {
    const seedPath = env.nkeySeed;
    opts.authenticator = nkeyAuthenticator(
      () => new Uint8Array(readFileSync(seedPath)),
    );
  }
  return opts;
}

// Links are the connections of a thrall. Without identities all of them are one. With identities the calls,
// the streams of the runtime and the JetStream of the app are in accounts of their own, and a connection
// belongs to one account.
export interface Links {
  readonly bus: NatsConnection; // calls, casts, heartbeats
  readonly storage: NatsConnection | undefined; // the thrall's mailbox and event log, to read from; undefined when it may read neither
  readonly app: NatsConnection; // what ctx.nats is: the JetStream of the app with the kv grant, else the bus
}

// The links of every connection that open made. What a Ctx carries is one of them (ctx.nats).
const linksOfConnection = new WeakMap<NatsConnection, Links>();

// linksOf returns the connections of the thrall that nc belongs to. A connection somebody opened
// themselves stands for all of them.
export function linksOf(nc: NatsConnection): Links {
  return linksOfConnection.get(nc) ?? { bus: nc, storage: nc, app: nc };
}

// NoStorageError is thrown when the thrall is to read a stream of its own and has no key to do it with.
export class NoStorageError extends Error {
  constructor() {
    super("the thrall has no connection to its streams");
    this.name = "NoStorageError";
  }
}

// The links a drain is closing.
const ending = new WeakSet<Links>();

// Lost is told that a connection other than the bus is closed for good though the thrall is not ending. The
// bus says so by itself: the heartbeats stop and the lord restarts the thrall. Without its streams or the
// JetStream of the app the thrall would look healthy and do nothing.
export type Lost = (account: Account, reason: string) => void;

const exitOnLost = (env: Env, name: string): Lost => (account, reason) => {
  newLogger({ component: "thrall", app: env.app, name }).error("connection closed for good - self-terminating for restart", { account, reason });
  process.exit(1);
};

// open connects the thrall that calls itself name.
export async function open(env: Env, name: string, lost: Lost = exitOnLost(env, name)): Promise<Links> {
  const own = env.identity;
  if (own && own.name !== name) {
    throw new Error(`the thrall calls itself "${name}" but the lord gave it the identity of "${own.name}"`);
  }
  const opened: NatsConnection[] = [];
  const to = async (account: Account): Promise<NatsConnection> => {
    // env.name -> carried in $SYS connection events (correlation) and in debugging.
    const nc = await connect(connectOptions(env, account));
    opened.push(nc);
    if (own) bindIdentity(nc, own);
    return nc;
  };
  try {
    const bus = await to("bus");
    const links: Links = own
      ? {
          bus,
          storage: own.mayConnectTo("storage") ? await to("storage") : undefined,
          app: own.mayConnectTo("kv") ? await to("kv") : bus,
        }
      : linksOf(bus);
    for (const nc of opened) linksOfConnection.set(nc, links);
    for (const [account, nc] of [["storage", links.storage], ["kv", links.app]] as const) {
      if (!nc || nc === bus) continue;
      void nc.closed().then((err) => {
        if (!ending.has(links)) lost(account, String(err ?? "closed by the thrall"));
      });
    }
    return links;
  } catch (err) {
    await Promise.all(opened.map((nc) => nc.close()));
    throw err;
  }
}

// drain ends the connections after a drain of the thrall. The bus goes last: the replies of the handlers
// that were just waited for leave over it, also when one of the others is gone already.
export async function drain(links: Links): Promise<void> {
  ending.add(links);
  const { bus, storage, app } = links;
  for (const nc of new Set([storage, app])) {
    if (nc && nc !== bus && !nc.isClosed()) await nc.drain();
  }
  await bus.drain();
}

// jetstreamOf and jetstreamManagerOf are how the SDK reaches the JetStream of the runtime's state. With an
// identity the state is in another account, which takes requests under a prefix. The library first asks
// about the account, which is not among the rights of a thrall (the answer would tell it about everybody's
// streams), so there it goes without.
const ofTheState = { checkAPI: false, apiPrefix: stateAPI } as const;

export function jetstreamOf(nc: NatsConnection): JetStreamClient {
  return ownerOf(nc) ? nc.jetstream(ofTheState) : nc.jetstream();
}

export function jetstreamManagerOf(nc: NatsConnection, opts: { timeout?: number } = {}): Promise<JetStreamManager> {
  return nc.jetstreamManager(ownerOf(nc) ? { ...opts, ...ofTheState } : opts);
}
