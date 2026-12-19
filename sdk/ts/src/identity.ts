// Identities ([identity] in the manifest): who a thrall is on the bus, what it may do there and who
// sent the message it handles. Mirrors sdk/go/thrall/identity.go and internal/identity; the addressing
// is pinned by testdata/wire/identity. With identities off nothing here changes what the SDK does.
//
// With identities on a call or cast carries its caller and its operation in the subject:
//
//   aether.<app>.<target>.call.<caller>.<op>
//
// The server checks the subject against the key of whoever publishes it, so the receiver reads the
// caller from something the caller could not choose.

import { nkeyAuthenticator, type Authenticator, type NatsConnection } from "nats";
import { decode, type Envelope } from "./envelope";
import { subjects } from "./subjects";

// ENV_NKEY carries the thrall's own nkey seed, the seed itself and not a path; ENV_RIGHTS what the
// manifest lets the thrall do, as JSON.
export const ENV_NKEY = "AETHER_NATS_NKEY";
// ENV_NKEY_STORAGE and ENV_NKEY_KV are the same for the further connections of the thrall (see Account).
export const ENV_NKEY_STORAGE = "AETHER_NATS_NKEY_STORAGE";
export const ENV_NKEY_KV = "AETHER_NATS_NKEY_KV";
export const ENV_RIGHTS = "AETHER_RIGHTS";

// OPERATOR is the caller of the operator CLI. No thrall can have this name while identities are on.
const OPERATOR = "_operator";
const INBOX = "_INBOX.id.";

// Identity is who sent a message, as the bus enforced it: the sender had no say in it.
export class Identity {
  constructor(
    // name is the sending thrall's name in the manifest, or the name a runtime child was started
    // under; empty for an unknown sender and for the operator.
    readonly name: string,
    // operator is set for a message from the operator CLI.
    readonly operator: boolean = false,
  ) {}

  // known reports whether the bus vouches for the sender.
  get known(): boolean {
    return this.operator || this.name !== "";
  }

  // is reports whether the sender is the thrall `name`. It is false for an unknown sender and for the
  // operator, so a check written with it refuses everyone while identities are off.
  is(name: string): boolean {
    return name !== "" && this.name === name;
  }

  // toString names the sender for a log or an audit record. No thrall can have the operator's name,
  // so the two are never mixed up.
  toString(): string {
    if (this.operator) return OPERATOR;
    return this.name || "unknown";
  }
}

// unknownCaller is the sender of every message while identities are off, and of what nobody sent.
export const unknownCaller = new Identity("");

export function identityOf(caller: string): Identity {
  return caller === OPERATOR ? new Identity("", true) : new Identity(caller);
}

// scopeKey makes an idempotency key the caller's own: two callers that use the same key are two
// operations, and the cached reply to one must not reach the other.
export function scopeKey(caller: Identity, key: string): string {
  return key && caller.known ? `${caller}/${key}` : key; // no name contains a slash
}

// --- subjects ---

const TOKEN = /^[A-Za-z0-9_-]+$/;
const utf8 = new TextEncoder();

// opToken writes an operation's name as one subject token. Letters, digits, "_" and "-" stay as they
// are; every other byte becomes "=" and two hex digits, so distinct names stay distinct and none can
// add a token or a wildcard. The empty name is a lone "=".
export function opToken(op: string): string {
  if (op === "") return "=";
  if (TOKEN.test(op)) return op;
  let token = "";
  for (const byte of utf8.encode(op)) {
    const char = String.fromCharCode(byte);
    token += TOKEN.test(char) ? char : `=${byte.toString(16).toUpperCase().padStart(2, "0")}`;
  }
  return token;
}

export const identified = {
  call: (app: string, target: string, caller: string, op: string) => `${subjects.call(app, target)}.${caller}.${opToken(op)}`,
  cast: (app: string, target: string, caller: string, op: string) => `${subjects.cast(app, target)}.${caller}.${opToken(op)}`,
  // What a thrall receives on: its calls, its casts, and both on the one subscription that keeps them
  // in order (the counterparts of subjects.call, cast and data).
  callsFromAnyone: (app: string, name: string) => `${subjects.call(app, name)}.*.*`,
  castsFromAnyone: (app: string, name: string) => `${subjects.cast(app, name)}.*.*`,
  dataFromAnyone: (app: string, name: string) => `${subjects.data(app, name)}.*.*`,
  // lordCtl is the lord's control channel as one caller addresses it.
  lordCtl: (caller: string) => `${subjects.lordCtl()}.${caller}`,
  // inbox is the prefix of the inboxes an identity receives its replies on. Each has its own, because
  // a shared one would let every thrall read the replies to all the others.
  inbox: (caller: string) => `${INBOX}${caller}`,
} as const;

// isInboxOf reports whether subject is a concrete inbox of the identity caller.
export function isInboxOf(caller: string, subject: string): boolean {
  const prefix = `${identified.inbox(caller)}.`;
  return caller !== "" && subject.startsWith(prefix) && subject.length > prefix.length;
}

// Addressed is what the subject of an identified message says about it.
export interface Addressed {
  verb: "call" | "cast";
  caller: string; // who sent it, as the server let it through
  op: string; // the operation, as opToken writes it
}

// parseFrom reads the subject of an identified call or cast; undefined for any other subject.
export function parseFrom(subject: string): Addressed | undefined {
  const tokens = subject.split(".");
  if (tokens.length !== 6 || tokens[0] !== "aether") return undefined;
  const [, , , verb, caller, op] = tokens;
  if (verb !== "call" && verb !== "cast") return undefined;
  return { verb, caller, op };
}

// --- rights ---

// NotAllowedError is thrown at once for what the manifest does not allow this thrall: a call or cast
// outside its calls list, startChild and stopChild without the spawn grant, rebuild of a log that is
// not declared event_log_use = "rebuild". It exists only with identities on.
export class NotAllowedError extends Error {
  constructor(what: string) {
    super(`${what}: not allowed by the manifest`);
    this.name = "NotAllowedError";
  }
}

// Rule is one entry of a calls list: a target ("*" for every thrall of the app) and optionally a
// single operation of it.
export interface Rule {
  target: string;
  op: string; // empty = every operation
}

// parseRule reads an entry of a calls list: "memory", "registry:describe" or "*".
export function parseRule(entry: string): Rule {
  const colon = entry.indexOf(":");
  const target = colon < 0 ? entry : entry.slice(0, colon);
  const op = colon < 0 ? "" : entry.slice(colon + 1);
  if (target !== "*" && !TOKEN.test(target)) throw new Error(`calls: "${entry}" does not name a thrall`);
  if (colon >= 0 && op === "") throw new Error(`calls: "${entry}" names no operation after the colon`);
  return { target, op };
}

// covered reports whether one of the rules allows op of target.
export function covered(rules: readonly Rule[], target: string, op: string): boolean {
  return rules.some((r) => (r.target === "*" || r.target === target) && (r.op === "" || r.op === op));
}

// --- the identity of this process ---

// Account is a part of the bus that a connection belongs to while identities are on. The calls are in
// "bus"; in "storage" a thrall reads its own mailbox and event log; "kv" has the JetStream of the app.
export type Account = "bus" | "storage" | "kv";

// OwnIdentity is who the lord made this process, and what it may do. The SDK knows the rights only to
// refuse the rest at once: the server drops a message that is not allowed without a word, and the
// sender would wait for its timeout. It is the server that enforces them.
export class OwnIdentity {
  readonly #seeds: Readonly<Record<Account, string | undefined>>; // private, so logging an identity cannot show them

  constructor(
    readonly app: string,
    readonly name: string,
    seeds: Readonly<Record<Account, string | undefined>>,
    private readonly rights: { calls: readonly Rule[]; spawn: boolean; replay: boolean },
  ) {
    this.#seeds = seeds;
  }

  // mayConnectTo reports whether the lord gave this process a key to the account.
  mayConnectTo(account: Account): boolean {
    return this.#seeds[account] !== undefined;
  }

  authenticator(account: Account): Authenticator {
    const seed = this.#seeds[account];
    if (seed === undefined) throw new Error(`identity: no key to the account "${account}"`);
    return nkeyAuthenticator(utf8.encode(seed));
  }

  mayCall(app: string, target: string, op: string): boolean {
    return app === this.app && covered(this.rights.calls, target, op);
  }

  get maySpawn(): boolean {
    return this.rights.spawn;
  }

  get mayReplay(): boolean {
    return this.rights.replay;
  }
}

// takeIdentity returns the identity the lord gave this process, undefined when it gave none. It takes
// the keys out of env, so programs the thrall starts with env: process.env do not inherit them. They have to
// be started that way: without the option Bun hands down the environment the process started with, the
// keys included - always in Bun.spawn and Bun.spawnSync, and in older versions (seen in 1.3.10) in
// spawnSync and execSync of child_process as well. Nothing done to process.env changes that. A web Worker
// gets the environment the process started with too.
export function takeIdentity(env: Record<string, string | undefined> = process.env): OwnIdentity | undefined {
  const take = (key: string) => {
    const seed = env[key] || undefined;
    delete env[key];
    return seed;
  };
  const seeds = { bus: take(ENV_NKEY), storage: take(ENV_NKEY_STORAGE), kv: take(ENV_NKEY_KV) };
  if (!seeds.bus) return undefined;
  let rights: { calls?: string[] | null; spawn?: boolean; replay?: boolean };
  try {
    rights = JSON.parse(env[ENV_RIGHTS] ?? "");
  } catch (err) {
    throw new Error(`identity: ${ENV_RIGHTS}: ${String(err)}`);
  }
  return new OwnIdentity(env.AETHER_APP ?? "", env.AETHER_NAME ?? "", seeds, {
    calls: (rights.calls ?? []).map(parseRule),
    spawn: rights.spawn === true,
    replay: rights.replay === true,
  });
}

// The connections this process opened with its identity. Any other one sends and receives as if
// identities were off: it has no name on the bus that the SDK could use.
const owners = new WeakMap<NatsConnection, OwnIdentity>();

export function bindIdentity(nc: NatsConnection, own: OwnIdentity): void {
  owners.set(nc, own);
}

export function ownerOf(nc: NatsConnection): OwnIdentity | undefined {
  return owners.get(nc);
}

// callSubject is the subject a call of op goes out on over nc. It throws NotAllowedError when the
// manifest does not allow the call.
export function callSubject(nc: NatsConnection, app: string, target: string, op: string): string {
  const own = ownerOf(nc);
  if (!own) return subjects.call(app, target);
  if (!own.mayCall(app, target, op)) throw new NotAllowedError(`call ${target}/${op}`);
  return identified.call(app, target, own.name, op);
}

// castSubject is callSubject for a cast.
export function castSubject(nc: NatsConnection, app: string, target: string, op: string): string {
  const own = ownerOf(nc);
  if (!own) return subjects.cast(app, target);
  if (!own.mayCall(app, target, op)) throw new NotAllowedError(`cast ${target}/${op}`);
  return identified.cast(app, target, own.name, op);
}

// lordCtlSubject is where this process asks the lord to start or stop a child.
export function lordCtlSubject(nc: NatsConnection): string {
  const own = ownerOf(nc);
  if (!own) return subjects.lordCtl();
  if (!own.maySpawn) throw new NotAllowedError("starting and stopping children needs the spawn grant");
  return identified.lordCtl(own.name);
}

// checkReplay throws when this process may not read its event log back over nc.
export function checkReplay(nc: NatsConnection): void {
  if (ownerOf(nc)?.mayReplay === false) {
    throw new NotAllowedError('replaying the event log needs event_log_use = "rebuild"');
  }
}

// The subjects a thrall receives on, with an identity or without.
export const receiveOn = {
  data: (nc: NatsConnection, app: string, name: string) =>
    ownerOf(nc) ? identified.dataFromAnyone(app, name) : subjects.data(app, name),
  calls: (nc: NatsConnection, app: string, name: string) =>
    ownerOf(nc) ? identified.callsFromAnyone(app, name) : subjects.call(app, name),
  casts: (nc: NatsConnection, app: string, name: string) =>
    ownerOf(nc) ? identified.castsFromAnyone(app, name) : subjects.cast(app, name),
} as const;

// --- reading a message ---

// Opened is a message's envelope and who sent it.
export interface Opened {
  e: Envelope;
  caller: Identity;
}

// ForeignMessageError is what openMessage throws for a message that does not stand by its subject.
export class ForeignMessageError extends Error {
  constructor() {
    super("the envelope is not what its subject says");
    this.name = "ForeignMessageError";
  }
}

const STRING_FIELDS = ["id", "trace", "idem", "kind", "from", "to", "op", "status"];
const INTEGER_FIELDS = ["v", "ts", "deadline"];
const ERROR_FIELDS = ["type", "code", "message"];

// checkFields throws unless the fields of an envelope have the types Go decodes them as, and drops those
// that are null, which Go reads as absent. A handler gets the trace and the id as they came and passes the
// trace on, so a wrong type would not end here: the next thrall would refuse the whole message.
function checkFields(e: Record<string, unknown>): void {
  for (const field of STRING_FIELDS) {
    if (e[field] === null) delete e[field];
    else if (e[field] !== undefined && typeof e[field] !== "string") throw new Error(`${field} is not a string`);
  }
  for (const field of INTEGER_FIELDS) {
    if (e[field] === null) delete e[field];
    else if (e[field] !== undefined && !(Number.isInteger(e[field]) && Math.abs(e[field] as number) <= 2 ** 63)) {
      throw new Error(`${field} is not an integer`);
    }
  }
  if (e.error === null) delete e.error;
  if (e.error === undefined) return;
  const error = e.error as Record<string, unknown>;
  if (typeof error !== "object" || Array.isArray(error)) throw new Error("error is not an object");
  if (ERROR_FIELDS.some((field) => typeof (error[field] ?? "") !== "string") || typeof (error.retryable ?? false) !== "boolean") {
    throw new Error("error is not an error");
  }
}

// openMessage reads the envelope of a message; from is what its subject says about it (parseFrom), which
// only counts with identities on. It throws for a message no handler may see: one that is not an
// envelope, and with identities on one that does not stand by its subject.
// The subject is what the server checked, so the kind and the operation of the envelope must be the ones
// it names; otherwise a thrall allowed one operation could run another through it, and an answer of the
// server's that someone had delivered here could pass for a message of theirs.
export function openMessage(identitiesOn: boolean, from: Addressed | undefined, data: Uint8Array): Opened {
  const e = decode(data);
  if (typeof e !== "object" || e === null || Array.isArray(e)) throw new Error("not an object");
  if (!identitiesOn) {
    // A deadline that is not a number is none. Compared as it is, an object could throw.
    if (e.deadline !== undefined && typeof e.deadline !== "number") delete e.deadline;
    return { e, caller: unknownCaller };
  }
  if (data[0] === 0xef) throw new Error("a byte order mark"); // which decode skips and Go does not take
  checkFields(e as unknown as Record<string, unknown>);
  if (!from || e.kind !== from.verb || opToken(e.op ?? "") !== from.op) throw new ForeignMessageError();
  return { e, caller: identityOf(from.caller) };
}

// mayAnswer reports whether a message's reply goes to an inbox of whoever sent it. The server checks only
// that this thrall may publish where it answers, so without this a caller could have the answer sent on
// as a call of this thrall's, or to somebody who waits for another answer.
export function mayAnswer(from: Addressed | undefined, reply: string | undefined): boolean {
  return !reply || (from !== undefined && isInboxOf(from.caller, reply));
}
