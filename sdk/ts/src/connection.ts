import { readFileSync } from "fs";
import {
  connect,
  nkeyAuthenticator,
  type ConnectionOptions,
  type JetStreamClient,
  type JetStreamManager,
  type NatsConnection,
} from "nats";
import { bindIdentity, identified, ownerOf, takeIdentity, type OwnIdentity } from "./identity";
import { newSecret } from "./request";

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

// readEnv takes the key of the thrall's identity out of process.env, so it finds one only once.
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
// the options unsecured, exactly as before. A thrall with an identity signs in with
// the key the lord gave it and receives every reply in inboxes of its own.
export function connectOptions(env: Env): ConnectionOptions {
  const opts: ConnectionOptions = { servers: env.natsUrl, name: env.name };
  if (env.caFile) {
    opts.tls = { caFile: env.caFile };
  }
  if (env.identity) {
    opts.authenticator = env.identity.authenticator();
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

// open connects the thrall that calls itself name.
export async function open(env: Env, name: string): Promise<NatsConnection> {
  const own = env.identity;
  if (own && own.name !== name) {
    throw new Error(`the thrall calls itself "${name}" but the lord gave it the identity of "${own.name}"`);
  }
  // env.name -> carried in $SYS connection events (correlation) and in debugging.
  const nc = await connect(connectOptions(env));
  if (own) bindIdentity(nc, own);
  return nc;
}

// jetstreamOf and jetstreamManagerOf are how the SDK reaches JetStream. The library first asks about the
// account, which is not among the rights of a thrall with an identity (the answer would tell it about
// everybody's streams), so there it goes without.
const withoutAccountCheck = { checkAPI: false } as const;

export function jetstreamOf(nc: NatsConnection): JetStreamClient {
  return ownerOf(nc) ? nc.jetstream(withoutAccountCheck) : nc.jetstream();
}

export function jetstreamManagerOf(nc: NatsConnection, opts: { timeout?: number } = {}): Promise<JetStreamManager> {
  return nc.jetstreamManager(ownerOf(nc) ? { ...opts, ...withoutAccountCheck } : opts);
}
