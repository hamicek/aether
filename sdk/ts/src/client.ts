import type { NatsConnection, NatsError } from "nats";
import { jetstreamManagerOf, jetstreamOf, linksOf } from "./connection";
import { decode, encode, ErrorType, type Envelope, type WireError } from "./envelope";
import { callSubject, castSubject, identityOf, lordCtlSubject, ownerOf, scopeKey } from "./identity";
import { request } from "./request";
import { subjects } from "./subjects";
import { deadlineAfter, messageDeadline } from "./deadline";
import { callWaitingForTarget } from "./waittarget";

export interface CallOpts {
  timeoutMs?: number;
  // Correlation id to stamp on the outgoing message. Omitted -> a fresh trace is minted (edge);
  // Ctx.call/Ctx.cast pass the current message's trace here to propagate it across a hop.
  trace?: string;
  // Stable idempotency key. On an idempotent thrall a retry carrying the same key is not
  // re-processed: a duplicate call returns the first reply, a duplicate cast is skipped. See AE-077.
  idempotencyKey?: string;
  // The app the target lives in: the message goes to aether.<app>.<target>.<verb> instead of the
  // sender's own app. This is how an application reaches a shared thrall deployed in another app.
  app?: string;
  // How long to wait for the target to come up on the bus. While the call rejects because nobody is
  // subscribed to the target ("no responders"), it is sent again after a pause (100 ms, doubling up
  // to 1 s, the last one cut short so that the last attempt is made when the wait ends); if that
  // attempt finds no target either, it rejects with that error, as a call without the option would
  // have at once. Nothing else is retried - a timeout, an error reply from the target (a refusal,
  // overloaded) or any other failure is thrown as it happens - so a message the target has received
  // is never sent again. Every attempt is a fresh call with timeoutMs; the wait is on top of it.
  // Omitted or 0 = no wait.
  //
  // From a handler (ctx.call) the wait also ends at the deadline of the message being handled, if
  // it has one and it comes first: the call gives up as soon as no further attempt fits before that
  // deadline. Mind that the handler waits inside the thrall's mailbox: the thrall handles no other
  // message meanwhile, and a drain waits for it too. Across a leaf node and a hub a missing target may surface as a timeout
  // rather than as no responders; such a call is then not retried (the safe direction). Mirrors the
  // Go SDK's WithWaitForTarget.
  waitForTargetMs?: number;
  // Called each time a call with waitForTargetMs found no target and is about to pause before
  // trying again, with the target and how long the call has waited so far - for an edge that wants
  // to tell its user the system is still coming up. An async function is awaited; what it throws
  // (or rejects with) ends the call with that error.
  onWaitingForTarget?: (target: string, waitedMs: number) => void | Promise<void>;
}

// A cast never learns whether anybody received it, so it has nothing to wait for.
export type CastOpts = Pick<CallOpts, "trace" | "idempotencyKey" | "app">;

// CallError = the error a call rejects with when the target answered with an error reply. It
// carries the reply's error as the target sent it, so a caller tells the outcomes apart instead of
// matching error text:
//
//   - type "refused": the thrall declined the request by a rule of its domain. `code` is the
//     thrall's stable machine code for the rule and `reason` the human sentence. A normal answer,
//     not a fault.
//   - type "handler_error" / "unknown_op" / "escalated": the request failed in the thrall.
//   - type "deadline_exceeded": the thrall got to the call after its deadline and dropped it
//     unexecuted (`retryable` is true).
//   - type "overloaded": the thrall's mailbox was full, so the call was refused at once and never
//     executed (`retryable` is true). See `overloaded` and isOverloaded.
//
// A thrall built with an SDK that predates refusals reports everything as "handler_error" with an
// empty code. A call that got no reply at all rejects with the NATS error (timeout, no responders),
// not a CallError. `message` stays "<type>: <reason>", the text a failed call has always had.
// Mirrors the Go SDK's CallError.
export class CallError extends Error {
  readonly type: string;
  readonly code: string;
  readonly reason: string;
  readonly retryable: boolean;

  constructor(error: WireError | undefined) {
    const type = error?.type ?? ErrorType.handler;
    const reason = error?.message ?? "error reply without detail";
    super(`${type}: ${reason}`);
    this.name = "CallError";
    this.type = type;
    this.code = error?.code ?? "";
    this.reason = reason;
    this.retryable = error?.retryable ?? false;
  }

  // refused = the target declined the request (as opposed to failing at it).
  get refused(): boolean {
    return this.type === ErrorType.refused;
  }

  // overloaded = the target refused the call because its mailbox was full. Nothing ran, so the
  // call may be retried, preferably after a pause, or sent elsewhere.
  get overloaded(): boolean {
    return this.type === ErrorType.overloaded;
  }
}

// isOverloaded reports whether err is a call refused by a full mailbox. It is false for every other
// outcome, including a transport error.
export function isOverloaded(err: unknown): boolean {
  return err instanceof CallError && err.overloaded;
}

// asRefusal returns the refusal behind err, or null when err is not one - a failure of the thrall,
// a transport error, or anything else.
export function asRefusal(err: unknown): CallError | null {
  return err instanceof CallError && err.refused ? err : null;
}

// refusalCode returns the code of the refusal behind err, or "" when err is not a refusal. It makes
// mapping refusals to outcomes a plain switch or table lookup on the code.
export function refusalCode(err: unknown): string {
  return asRefusal(err)?.code ?? "";
}

// Client calls and casts to thralls over a NATS connection. It needs nothing else: no lord, no
// environment, no running thrall - so a gateway, a CLI, a test or a library can talk to the ether
// with the same envelope a thrall's own ctx.call produces. `app` is the app it addresses by
// default; `defaults.trace` is carried by every send that does not name its own. A Client is
// immutable. Mirrors the Go SDK's Client.
export class Client {
  private readonly nc: NatsConnection;

  // nc may be the ctx.nats of a thrall, whose calls go over another connection when it has the kv grant.
  constructor(
    nc: NatsConnection,
    readonly app: string,
    private readonly defaults: { trace?: string } = {},
  ) {
    this.nc = linksOf(nc).bus;
  }

  // with returns a copy of the client with another default app and/or trace, leaving this one
  // untouched - e.g. binding a per-request trace to a long-lived client: client.with({ trace }).
  with(overrides: { app?: string; trace?: string }): Client {
    return new Client(this.nc, overrides.app || this.app, { trace: overrides.trace || this.defaults.trace });
  }

  // call = synchronous request/reply (GenServer.call). Resolves with the reply payload; rejects
  // with a CallError when the target answered with an error reply, or with the NATS error when no
  // reply arrived. The envelope carries the instant this call stops waiting, so a thrall that only
  // gets to it later drops it instead of executing a request nobody is waiting for. With
  // opts.waitForTargetMs it is sent again while nobody is subscribed to the target (see CallOpts).
  async call<R = unknown>(target: string, op: string, payload: unknown = {}, opts: CallOpts = {}): Promise<R> {
    return sendCall<R>(this.nc, opts.app || this.app, target, op, payload, { ...opts, trace: opts.trace || this.defaults.trace });
  }

  // cast = fire-and-forget (GenServer.cast): it says nothing about whether the target received
  // or handled the message.
  cast(target: string, op: string, payload: unknown = {}, opts: CastOpts = {}): void {
    this.nc.publish(castSubject(this.nc, opts.app || this.app, target, op), encode(castEnvelope(target, op, payload, this.sendOpts(opts))));
  }

  // castConfirmed = a cast to a durable thrall that resolves only once the message is durably
  // stored in the target's mailbox; see castConfirmed below.
  async castConfirmed(target: string, op: string, payload: unknown = {}, opts: CastConfirmedOpts = {}): Promise<void> {
    await sendConfirmedCast(this.nc, opts.app || this.app, target, op, payload, this.sendOpts(opts));
  }

  private sendOpts<T extends CastOpts>(opts: T): T {
    return { ...opts, trace: opts.trace || this.defaults.trace };
  }
}

const DEFAULT_CALL_TIMEOUT_MS = 5000;

// sendCall is a call over an explicit connection and app. notAfterMs, the deadline of the message a
// handler is handling, ends a wait for the target no later than that.
async function sendCall<R>(
  nc: NatsConnection,
  appName: string,
  target: string,
  op: string,
  payload: unknown,
  opts: CallOpts,
  notAfterMs?: number,
): Promise<R> {
  const subject = callSubject(nc, appName, target, op);
  const timeoutMs = opts.timeoutMs ?? DEFAULT_CALL_TIMEOUT_MS;
  const trace = orNewTrace(opts.trace); // one trace for every attempt: they are one operation
  const attempt = async (): Promise<R> => {
    const now = Date.now();
    const req: Envelope = {
      v: 1,
      id: nextId(),
      trace,
      idem: opts.idempotencyKey,
      kind: "call",
      to: target,
      op,
      payload,
      ts: now,
      deadline: deadlineAfter(now, timeoutMs),
    };
    const msg = await request(nc, subject, encode(req), timeoutMs);
    const reply = decode(msg.data);
    if (reply.status === "error") throw new CallError(reply.error);
    return reply.payload as R;
  };
  if (!opts.waitForTargetMs || opts.waitForTargetMs <= 0) return attempt();
  return callWaitingForTarget(target, { waitMs: opts.waitForTargetMs, notAfterMs, onWaiting: opts.onWaitingForTarget }, attempt);
}

// The connection of the thrall running in this process (set by start(), or manually by a
// standalone script via useConnection()). It backs the module-level call/cast, which address the
// app named by AETHER_APP. Code that is not a thrall should build its own Client instead.
let shared: NatsConnection | null = null;

export function useConnection(nc: NatsConnection): void {
  shared = nc;
}

// own is the client over the shared connection. The app is read per send, as it always was, so a
// script may set AETHER_APP after useConnection().
function own(): Client {
  return new Client(sharedConnection(), ownApp());
}

function sharedConnection(): NatsConnection {
  if (!shared) {
    throw new Error("no connection - call start() or useConnection(nc)");
  }
  return shared;
}

function ownApp(): string {
  return process.env.AETHER_APP ?? "";
}

let seq = 0;
function nextId(): string {
  return `${Date.now().toString(36)}-${(seq++).toString(36)}`;
}

// newTrace mints a fresh correlation id for an edge (a message that starts a new operation).
export function newTrace(): string {
  return `t-${nextId()}`;
}

// orNewTrace returns the given trace, or a fresh one when it is empty.
export function orNewTrace(trace?: string): string {
  return trace && trace.length > 0 ? trace : newTrace();
}

// call = synchronous request/reply with a timeout (GenServer.call) to another thrall, over this
// process's shared connection. See Client.call for what it resolves and rejects with.
// It is async so that a missing connection rejects the returned promise, as it always did, rather
// than throwing synchronously.
export async function call<R = unknown>(target: string, op: string, payload: unknown = {}, opts: CallOpts = {}): Promise<R> {
  return own().call<R>(target, op, payload, opts);
}

// ctxCall is the call behind a handler's ctx.call: over this process's shared connection, carrying
// the trace of the message being handled, with a wait for the target that ends no later than that
// message's deadline. Internal: index.ts does not export it.
export async function ctxCall<R = unknown>(
  ctx: { trace: string },
  target: string,
  op: string,
  payload: unknown = {},
  opts: CallOpts = {},
): Promise<R> {
  const withTrace = { ...opts, trace: opts.trace || ctx.trace };
  return sendCall<R>(sharedConnection(), opts.app || ownApp(), target, op, payload, withTrace, messageDeadline(ctx));
}

// cast = fire-and-forget (GenServer.cast). Pass opts.trace to propagate a trace (Ctx.cast
// does this); omitted -> a fresh trace is minted.
export function cast(target: string, op: string, payload: unknown = {}, opts: CastOpts = {}): void {
  own().cast(target, op, payload, opts);
}

// castEnvelope builds the envelope shared by the plain and the confirmed cast.
function castEnvelope(target: string, op: string, payload: unknown, opts: { trace?: string; idempotencyKey?: string }): Envelope {
  return { v: 1, id: nextId(), trace: orNewTrace(opts.trace), idem: opts.idempotencyKey, kind: "cast", to: target, op, payload, ts: Date.now() };
}

export interface CastConfirmedOpts {
  // Upper bound for the whole send (mailbox lookup + stored ack). Default 5000, like call.
  timeoutMs?: number;
  trace?: string;
  // Stable idempotency key, also sent as Nats-Msg-Id: a retry carrying the same key lands once
  // in the mailbox within its duplicate window.
  idempotencyKey?: string;
  // The app the target lives in, when it is not the sender's own (see CallOpts.app).
  app?: string;
}

// NotDurableError = a confirmed cast whose target has no durable mailbox. Nothing is sent: a
// JetStream publish to such a target would reach its core subscription, be processed and never
// be acknowledged, so the sender would time out, retry and get it processed twice.
export class NotDurableError extends Error {
  constructor(readonly target: string) {
    super(`confirmed cast to "${target}": target has no durable mailbox`);
    this.name = "NotDurableError";
  }
}

// JetStream API error code for "stream not found" (nats.js exposes no named constant for it).
const STREAM_NOT_FOUND = 10059;

// Mailboxes confirmed to exist, per connection (whether a stream exists is a property of the
// cluster a connection talks to). Only a positive answer is cached, so a target provisioned as
// durable later works immediately; a mailbox deleted after it was cached makes the publish fail,
// never succeed silently.
const knownMailboxes = new WeakMap<NatsConnection, Set<string>>();

// castConfirmed = a cast to a durable thrall that resolves only once the message is durably
// stored in the target's mailbox. Resolving means stored; a rejection means the message may not
// be stored and the caller decides whether to retry (with the same idempotencyKey, so a retry of
// a message that did land is deduplicated). A target without a mailbox rejects with
// NotDurableError. Mirrors the Go SDK CastConfirmed.
export async function castConfirmed(target: string, op: string, payload: unknown = {}, opts: CastConfirmedOpts = {}): Promise<void> {
  await own().castConfirmed(target, op, payload, opts);
}

// sendConfirmedCast is castConfirmed over an explicit connection and app.
export async function sendConfirmedCast(
  nc: NatsConnection,
  appName: string,
  target: string,
  op: string,
  payload: unknown,
  opts: CastConfirmedOpts,
): Promise<void> {
  const subject = castSubject(nc, appName, target, op);
  const deadline = Date.now() + (opts.timeoutMs ?? 5000);
  const stream = subjects.stream(appName, target);
  await ensureMailbox(nc, stream, target, deadline);
  await jetstreamOf(nc).publish(subject, encode(castEnvelope(target, op, payload, opts)), {
    // Only the target's mailbox may acknowledge the write, never another stream on the subject.
    expect: { streamName: stream },
    timeout: remainingMs(deadline),
    // The stream drops a second message with the same id, whoever sent it, so the key has to be the
    // sender's own here as well.
    ...(opts.idempotencyKey ? { msgID: scopeKey(identityOf(ownerOf(nc)?.name ?? ""), opts.idempotencyKey) } : {}),
  });
}

async function ensureMailbox(nc: NatsConnection, stream: string, target: string, deadline: number): Promise<void> {
  if (knownMailboxes.get(nc)?.has(stream)) return;
  const jsm = await jetstreamManagerOf(nc, { timeout: remainingMs(deadline) });
  try {
    await jsm.streams.info(stream);
  } catch (err) {
    if ((err as NatsError).api_error?.err_code === STREAM_NOT_FOUND) throw new NotDurableError(target);
    throw err;
  }
  let known = knownMailboxes.get(nc);
  if (!known) {
    known = new Set();
    knownMailboxes.set(nc, known);
  }
  known.add(stream);
}

function remainingMs(deadline: number): number {
  return Math.max(1, deadline - Date.now());
}

// SpawnSpec = the request to spawn a child at runtime. Mirrors internal/wire.SpawnSpec:
// the subset of a manifest thrall relevant to a dynamic child (always local, single), plus how it
// starts (SpawnStart).
export type SpawnSpec = SpawnOptions & SpawnStart;

// SpawnStart = how the child starts, by exactly one of two ways: cmd is a shell command line (run as
// `sh -c '<cmd>'`), exec an argv run directly, without a shell, so its arguments reach the program as
// written. The lord refuses both and neither; the type rules them out at compile time.
export type SpawnStart = { cmd: string; exec?: never } | { exec: string[]; cmd?: never };

// SpawnOptions = the part of a SpawnSpec that does not depend on how the child starts.
export interface SpawnOptions {
  name: string;
  restart?: string; // permanent | transient | temporary (default permanent)
  durable?: boolean; // true -> casts go through JetStream
  eventLog?: boolean; // true -> provision an event-sourcing log (Append/Rebuild)
  mailboxMax?: number; // mailbox limit in messages (default DEFAULT_MAILBOX_MAX)
  mailboxMaxBytes?: number; // mailbox limit in bytes (default DEFAULT_MAILBOX_MAX_BYTES)
  maxDeliver?: number; // handler starts a durable cast gets before it is poison (default DEFAULT_MAX_DELIVER)
  // With identities on (the lord refuses them otherwise). calls and grants cannot exceed those of the
  // parent, except that the child may call its parent.
  calls?: string[]; // whom the child may call: "memory", "registry:describe", "*"; none = nobody
  grants?: string[]; // "kv" and "spawn"
  eventLogUse?: "audit" | "rebuild"; // required with eventLog: "audit" writes it, "rebuild" also reads it back
}

// lordControl sends a spawn/stop request on the lord's control channel and returns the
// reply payload, or throws with the lord's refusal. `nc` is passed explicitly so this
// works both from a thrall's ctx and from a standalone client connection.
async function lordControl(
  nc: NatsConnection,
  op: "spawn" | "stop",
  payload: unknown,
  opts: CallOpts = {},
): Promise<unknown> {
  const req: Envelope = { v: 1, id: nextId(), kind: "ctl", op, payload, ts: Date.now() };
  const { bus } = linksOf(nc);
  const msg = await request(bus, lordCtlSubject(bus), encode(req), opts.timeoutMs ?? 5000);
  const reply = decode(msg.data);
  if (reply.status === "error") throw new CallError(reply.error);
  return reply.payload;
}

// startChild asks the lord to spawn a new thrall at runtime - a child not in the
// manifest (a driver per connection, a worker per request). The lord supervises it
// one_for_one, outside any group strategy. Returns the child's name.
export async function startChild(nc: NatsConnection, spec: SpawnSpec, opts: CallOpts = {}): Promise<string> {
  // Map to the wire shape (snake_case keys the lord unmarshals); undefined fields drop out.
  const payload = {
    name: spec.name,
    cmd: spec.cmd,
    exec: spec.exec,
    restart: spec.restart,
    durable: spec.durable,
    event_log: spec.eventLog,
    mailbox_max: spec.mailboxMax,
    mailbox_max_bytes: spec.mailboxMaxBytes,
    max_deliver: spec.maxDeliver,
    calls: spec.calls,
    grants: spec.grants,
    event_log_use: spec.eventLogUse,
  };
  const reply = (await lordControl(nc, "spawn", payload, opts)) as { name: string };
  return reply.name;
}

// stopChild asks the lord to drain and stop a dynamic child started via startChild.
export async function stopChild(nc: NatsConnection, name: string, opts: CallOpts = {}): Promise<void> {
  await lordControl(nc, "stop", { name }, opts);
}
