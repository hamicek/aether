// FSM is the second thrall behaviour (alongside the GenServer thrall), mirroring the Go SDK's
// StartFSM and OTP's gen_statem: a finite state machine that is always in exactly one named
// state and dispatches an incoming message to the current state's reaction for that op.
// Processing is serialized on a single promise chain (like the GenServer thrall), so a state
// timeout event never interleaves an in-flight handler. Events on the wire are ordinary
// call/cast - the envelope is unchanged.

import type { NatsConnection, Subscription } from "nats";
import { decode, encode, ErrorType, type Envelope, type HeartbeatMetrics, type ThrallDescribe } from "./envelope";
import { subjects } from "./subjects";
import { open, readEnv } from "./connection";
import { useConnection, ctxCall, cast, castConfirmed, startChild, stopChild, orNewTrace } from "./client";
import { newLogger, type Logger } from "./log";
import { setMessageDeadline } from "./deadline";
import { appendEvent } from "./rebuild";
import { startFencingIfSingleton, startLordLivenessFencing, fenceConfigFromEnv } from "./fencing";
import { Mailbox, mailboxLimitsFromEnv, subscribeMailbox, type MailboxRoutes, type Slot } from "./mailbox";
import { readDurableCasts } from "./durable";
import {
  subscribeVerb,
  startHeartbeat,
  okReply,
  errReply,
  asRefuse,
  refusedReply,
  DeadlineGate,
  type Ctx,
} from "./thrall";

// FSM_STATE_OP is a reserved call op the machine answers itself with the current state, so it
// is observable from outside without any application code.
const FSM_STATE_OP = "_state";

export interface Event {
  op: string;
  payload: unknown;
  kind: "call" | "cast" | "timeout";
}

// StateTimeout arms a timeout on a state: if no transition out of it happens within `after`
// milliseconds, the machine delivers a timeout event with op `op` to the current state.
export interface StateTimeout {
  after: number; // milliseconds
  op: string;
}

export interface Outcome<D> {
  next?: string; // undefined/"" = stay in the current state
  data: D;
  reply?: unknown; // for call events
  timeout?: StateTimeout; // (re-)arm a state timeout, even while staying
}

export interface Reaction<D> {
  guard?: (data: D, ev: Event) => boolean; // optional; absent = always
  fn: (ev: Event, data: D, ctx: Ctx) => Promise<Outcome<D>> | Outcome<D>;
}

export interface State<D> {
  on: Record<string, Reaction<D>>;
  timeout?: StateTimeout;
}

export interface FSMDef<D> {
  name: string;
  initial: string;
  init: (ctx: Ctx) => Promise<D> | D;
  states: Record<string, State<D>>;
  terminate?: (reason: string, state: string, data: D) => void | Promise<void>;
  // version is the machine's self-declared build, reported in the heartbeat's self-description
  // (see ThrallDef.version). Optional; omitted means unversioned.
  version?: string;
}

// fsmDescribe builds an FSM's self-description: the union of every state's reaction ops (each is
// dispatchable as a call or a cast, so it appears in both sets), plus the reserved _state call op.
// The developer declares no operations - they are the reaction keys already present in the states.
export function fsmDescribe<D>(def: FSMDef<D>): ThrallDescribe {
  const events = [...new Set(Object.values(def.states).flatMap((s) => Object.keys(s.on)))].sort();
  const d: ThrallDescribe = { call_ops: [...events, FSM_STATE_OP].sort() };
  if (events.length) d.cast_ops = events;
  if (def.version) d.version = def.version;
  return d;
}

// Machine is the serialized state-machine core, independent of NATS (so it is unit-testable).
// send enqueues an event on the machine's mailbox. An event from the bus comes with the slot the
// mailbox admitted it into; one sent without a slot (in process) takes its place unconditionally.
export interface Machine<D> {
  send(ev: Event, req: Envelope | undefined, respond?: (reply: Envelope) => void, slot?: Slot): Promise<void>;
  state(): string;
  data(): D;
  snapshot(): HeartbeatMetrics;
  drain(): Promise<void>; // resolves when the currently-enqueued mailbox jobs have completed
  stop(): void;
}

// createMachine builds the serialized dispatch + timeout machinery for an FSM. All state
// mutation happens on the mailbox's serialized queue, so events never interleave. The mailbox is
// the thrall's (startFSM admits the bus traffic into it); a machine built on its own gets one with
// the limits from the environment.
export function createMachine<D>(
  def: FSMDef<D>,
  ctx: Ctx,
  initialData: D,
  log: Logger,
  mailbox: Mailbox = new Mailbox(mailboxLimitsFromEnv(), log),
): Machine<D> {
  let current = def.initial;
  let data = initialData;

  // Turns away calls whose caller has stopped waiting, before they become an event.
  const gate = new DeadlineGate(mailbox, log);

  // State-timeout machinery: a generation token so a timer that fires after being superseded
  // (a transition or a re-arm) is recognized as stale and ignored.
  let timeoutGen = 0;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const armTimeout = (to?: StateTimeout): void => {
    timeoutGen++;
    if (timer) {
      clearTimeout(timer);
      timer = undefined;
    }
    if (!to) return;
    const gen = timeoutGen;
    const op = to.op;
    timer = setTimeout(() => {
      // A state timeout is the machine's own event, never turned away by the admission rule.
      void enqueue({ op, payload: {}, kind: "timeout" }, undefined, undefined, mailbox.occupy(0), gen);
    }, to.after);
    timer.unref?.();
  };

  const enter = (next: string, override?: StateTimeout): void => {
    const from = current;
    if (!def.states[next]) {
      log.warn("fsm transition to unknown state", { from, to: next });
    }
    current = next;
    log.info("fsm transition", { from, to: next });
    armTimeout(override ?? def.states[next]?.timeout);
  };

  const unhandled = (
    ev: Event,
    req: Envelope | undefined,
    respond: ((reply: Envelope) => void) | undefined,
    type: string,
    message: string,
  ): void => {
    log.warn("fsm unhandled event", { state: current, op: ev.op, kind: ev.kind, reason: type });
    if (respond && req) respond(errReply(req, type, message));
  };

  const dispatch = async (
    ev: Event,
    req: Envelope | undefined,
    respond: ((reply: Envelope) => void) | undefined,
  ): Promise<void> => {
    ctx.trace = orNewTrace(ev.kind === "timeout" ? undefined : req?.trace);
    ctx.msgId = req?.id ?? "";
    setMessageDeadline(ctx, ev.kind === "call" ? req?.deadline : undefined); // nobody waits for a cast or a timeout
    log.debug("fsm event", { state: current, op: ev.op, kind: ev.kind, trace: ctx.trace });

    if (ev.kind === "call" && ev.op === FSM_STATE_OP) {
      if (respond && req) respond(okReply(req, { state: current }));
      return;
    }

    const r = def.states[current]?.on[ev.op];
    if (!r) {
      unhandled(ev, req, respond, "no_transition", `no transition for op ${ev.op} in state ${current}`);
      return;
    }
    if (r.guard && !r.guard(data, ev)) {
      unhandled(ev, req, respond, "guard_rejected", `guard rejected op ${ev.op} in state ${current}`);
      return;
    }

    let out: Outcome<D>;
    try {
      out = await r.fn(ev, data, ctx);
    } catch (err) {
      const refusal = asRefuse(err);
      if (refusal) {
        // The reaction declined the event by a domain rule: no transition, no data change, and
        // (unlike a failure) nothing to report as an error.
        log.debug("fsm event refused", { state: current, op: ev.op, code: refusal.code });
        if (respond && req) respond(refusedReply(req, refusal));
        return;
      }
      log.error("fsm handler failed", { state: current, op: ev.op, err: String(err) });
      if (respond && req) respond(errReply(req, ErrorType.handler, String(err)));
      return;
    }
    data = out.data;
    if (respond && req) respond(okReply(req, out.reply));
    if (out.next && out.next !== current) enter(out.next, out.timeout);
    else if (out.timeout) armTimeout(out.timeout);
  };

  // enqueue puts an event that holds slot onto the serialized queue. `gen` (set only by the timer)
  // drops a stale timeout that a newer arm/transition has superseded.
  function enqueue(
    ev: Event,
    req: Envelope | undefined,
    respond: ((reply: Envelope) => void) | undefined,
    slot: Slot,
    gen?: number,
  ): Promise<void> {
    return mailbox.enqueue(async () => {
      // A call whose caller has given up never becomes an event.
      if (ev.kind === "call" && req && respond && gate.drop(req, slot, respond)) return;
      mailbox.started();
      try {
        if (gen !== undefined && gen !== timeoutGen) return; // superseded timeout
        await dispatch(ev, req, respond);
      } finally {
        mailbox.finish(slot);
      }
    });
  }

  armTimeout(def.states[current]?.timeout); // arm the initial state's timeout

  return {
    send: (ev, req, respond, slot) => enqueue(ev, req, respond, slot ?? mailbox.occupy(0)),
    state: () => current,
    data: () => data,
    snapshot: () => mailbox.snapshot(),
    drain: () => mailbox.idle(),
    stop: () => {
      timeoutGen++;
      if (timer) {
        clearTimeout(timer);
        timer = undefined;
      }
    },
  };
}

// defFSM is a typed identity helper (mirrors defThrall).
export function defFSM<D>(def: FSMDef<D>): FSMDef<D> {
  return def;
}

export async function startFSM<D>(def: FSMDef<D>): Promise<void> {
  const env = readEnv();
  const name = def.name || env.name;
  if (!def.initial) throw new Error(`fsm ${name}: initial state is required`);
  if (typeof def.init !== "function") throw new Error(`fsm ${name}: init is required`);
  if (!def.states[def.initial]) throw new Error(`fsm ${name}: initial state ${def.initial} is not in states`);
  const durable = process.env.AETHER_DURABLE === "1";
  const nc: NatsConnection = await open(env);
  useConnection(nc);
  const log = newLogger({ component: "thrall", app: env.app, name });
  const ctx: Ctx = {
    nats: nc,
    name,
    app: env.app,
    log,
    trace: "",
    msgId: "",
    singletonEpoch: fenceConfigFromEnv()?.epoch ?? 0,
    call: (target, op, payload = {}, opts = {}) => ctxCall(ctx, target, op, payload, opts),
    cast: (target, op, payload = {}, opts = {}) => cast(target, op, payload, { ...opts, trace: ctx.trace }),
    castConfirmed: (target, op, payload = {}, opts = {}) => castConfirmed(target, op, payload, { ...opts, trace: ctx.trace }),
    append: (event, opts) => appendEvent(nc, env.app, name, event, opts),
    startChild: (spec, opts) => startChild(nc, spec, opts),
    stopChild: (childName, opts) => stopChild(nc, childName, opts),
  };

  const mailbox = new Mailbox(mailboxLimitsFromEnv(), log);
  const machine = createMachine(def, ctx, await def.init(ctx), log, mailbox);

  // onCall/onCast return the send promise so the durable consumer can await processing before
  // it acks (process-then-ack, at-least-once) - matching the Go/Python SDKs and the GenServer.
  const onCall = (e: Envelope, respond: (d: Uint8Array) => void, slot: Slot): Promise<void> =>
    machine.send({ op: e.op ?? "", payload: e.payload, kind: "call" }, e, (reply) => respond(encode(reply)), slot);
  const onCast = (e: Envelope, slot: Slot): Promise<void> =>
    machine.send({ op: e.op ?? "", payload: e.payload, kind: "cast" }, e, undefined, slot);
  // Nobody awaits a message from the bus; a rejection happened outside the reaction (the bus went
  // away mid-reply) and is logged.
  const routes: MailboxRoutes = {
    call: (e, respond, slot) => void onCall(e, respond, slot).catch((err) => log.error("fsm event failed outside its reaction", { op: e.op, err: String(err) })),
    cast: (e, slot) => void onCast(e, slot).catch((err) => log.error("fsm event failed outside its reaction", { op: e.op, err: String(err) })),
  };

  // The subscriptions the machine reads its events from, and the durable reader; a drain stops
  // them first.
  const inbound: Subscription[] = [];
  let durableCasts: Promise<void> | undefined;
  if (durable) {
    inbound.push(subscribeMailbox(nc, subjects.call(env.app, name), mailbox, routes, log));
    inbound.push(subscribeVerb(nc, subjects.info(env.app, name), () => {})); // info is out-of-band; not an FSM event yet
    // awaits onCast -> processes before ack; a durable cast already holds its place in the mailbox
    // from the moment the reader took it, so no admission rule applies to it
    durableCasts = readDurableCasts(nc, env.app, name, mailbox, log, (e, slot) => onCast(e, slot));
  } else {
    inbound.push(subscribeMailbox(nc, subjects.data(env.app, name), mailbox, routes, log));
  }

  const ctlSub = nc.subscribe(subjects.ctl(name));
  void (async () => {
    for await (const msg of ctlSub) {
      const e = decode(msg.data);
      if (e.op === "drain" || e.op === "shutdown") {
        // Stop reading (the durable reader finishes the cast whose turn has come and leaves the
        // rest of its batch for redelivery), then finish every event already admitted.
        for (const sub of inbound) sub.unsubscribe();
        mailbox.close();
        await durableCasts;
        await machine.drain();
        machine.stop();
        await def.terminate?.(e.op, machine.state(), machine.data());
        await nc.drain();
        process.exit(0);
      }
    }
  })();

  startHeartbeat(nc, name, () => machine.snapshot(), () => fsmDescribe(def));
  await startFencingIfSingleton(nc, name, log);
  await startLordLivenessFencing(nc, name, log);
}
