// EventManager is the third thrall behaviour (alongside the GenServer thrall and the FSM),
// mirroring the Go SDK's StartEvent and OTP's gen_event: an event manager holding an ordered
// set of handlers. One async event (a cast to the manager's name) is dispatched to EVERY handler
// in registration order on the same serialized mailbox, and each handler keeps its own state.
// This is what raw NATS fan-out (N independent subscribers) does NOT give: co-located, ordered
// handlers. A handler that throws is logged and skipped; the others still run.
//
// v1 scope: handlers are declared statically; events are async (cast). A call to an event manager
// is answered with an error rather than a silent timeout.

import type { NatsConnection, Subscription } from "nats";
import { decode, encode, type Envelope, type HeartbeatMetrics } from "./envelope";
import { subjects } from "./subjects";
import { open, readEnv } from "./connection";
import { useConnection, ctxCall, cast, castConfirmed, startChild, stopChild, orNewTrace } from "./client";
import { newLogger, type Logger } from "./log";
import { setMessageDeadline } from "./deadline";
import { appendEvent } from "./rebuild";
import { startFencingIfSingleton, startLordLivenessFencing, fenceConfigFromEnv } from "./fencing";
import { Mailbox, mailboxLimitsFromEnv, subscribeMailbox, type MailboxRoutes, type Slot } from "./mailbox";
import { subscribeVerb, startHeartbeat, errReply, type Ctx } from "./thrall";
import { readDurableCasts } from "./durable";

// EventMsg is one input to the manager: an op and its payload. (Events are async casts; there is
// no per-event reply in v1.)
export interface EventMsg {
  op: string;
  payload: unknown;
}

// EventHandler is one reaction registered in the manager. It keeps its own state, seeded by init
// and threaded through handleEvent, which returns the handler's new state.
export interface EventHandler<S = any> {
  init?: (ctx: Ctx) => Promise<S> | S;
  handleEvent: (ev: EventMsg, state: S, ctx: Ctx) => Promise<S> | S;
}

// EventManagerDef defines an event-manager thrall. `handlers` is keyed by handler name; the object
// insertion order IS the registration (dispatch) order.
export interface EventManagerDef {
  name: string;
  handlers: Record<string, EventHandler>;
  terminate?: (reason: string) => void | Promise<void>;
  // version is the manager's self-declared build, reported in the heartbeat's self-description
  // (see ThrallDef.version). Optional; omitted means unversioned.
  version?: string;
}

// EventBus is the serialized fan-out core, independent of NATS (so it is unit-testable). send
// enqueues an event on the manager's mailbox: an event from the bus comes with the slot the
// mailbox admitted it into, one sent without a slot (in process) takes its place unconditionally.
export interface EventBus {
  send(ev: EventMsg, trace?: string, slot?: Slot): Promise<void>;
  stateOf(name: string): unknown;
  snapshot(): HeartbeatMetrics;
  drain(): Promise<void>; // resolves when the enqueued mailbox jobs have completed
}

// createEventBus builds the serialized fan-out. All handler state mutation happens on the
// mailbox's serialized queue, so events never interleave and each handler keeps its state to
// itself. The mailbox is the manager's (startEvent admits the bus traffic into it); a bus built on
// its own gets one with the limits from the environment.
export function createEventBus(
  def: EventManagerDef,
  ctx: Ctx,
  initialStates: Record<string, unknown>,
  log: Logger,
  mailbox: Mailbox = new Mailbox(mailboxLimitsFromEnv(), log),
): EventBus {
  const names = Object.keys(def.handlers);
  const states: Record<string, unknown> = { ...initialStates };

  const dispatch = async (ev: EventMsg, trace?: string): Promise<void> => {
    ctx.trace = orNewTrace(trace);
    setMessageDeadline(ctx, undefined); // an event is a cast: nobody waits for it
    log.debug("event", { op: ev.op, handlers: names.length, trace: ctx.trace });
    for (const name of names) {
      try {
        // On success the handler's state advances; a throw leaves it unchanged (the assignment
        // never runs) and is isolated so the remaining handlers still process the event.
        states[name] = await def.handlers[name].handleEvent(ev, states[name], ctx);
      } catch (err) {
        log.error("event handler failed", { handler: name, op: ev.op, err: String(err) });
      }
    }
  };

  function send(ev: EventMsg, trace?: string, slot: Slot = mailbox.occupy(0)): Promise<void> {
    return mailbox.enqueue(async () => {
      mailbox.started();
      try {
        await dispatch(ev, trace);
      } finally {
        mailbox.finish(slot);
      }
    });
  }

  return {
    send,
    stateOf: (name) => states[name],
    snapshot: () => mailbox.snapshot(),
    drain: () => mailbox.idle(),
  };
}

// defEvent is a typed identity helper (mirrors defThrall / defFSM).
export function defEvent(def: EventManagerDef): EventManagerDef {
  return def;
}

export async function startEvent(def: EventManagerDef): Promise<void> {
  const env = readEnv();
  const name = def.name || env.name;
  const handlerNames = Object.keys(def.handlers ?? {});
  if (handlerNames.length === 0) throw new Error(`event manager ${name}: at least one handler is required`);
  for (const hn of handlerNames) {
    if (typeof def.handlers[hn].handleEvent !== "function") {
      throw new Error(`event manager ${name}: handler ${hn} has no handleEvent`);
    }
  }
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
    msgId: "", // gen_event is fan-out notification, not command handling; no per-event id is threaded
    singletonEpoch: fenceConfigFromEnv()?.epoch ?? 0,
    call: (target, op, payload = {}, opts = {}) => ctxCall(ctx, target, op, payload, opts),
    cast: (target, op, payload = {}, opts = {}) => cast(target, op, payload, { ...opts, trace: ctx.trace }),
    castConfirmed: (target, op, payload = {}, opts = {}) => castConfirmed(target, op, payload, { ...opts, trace: ctx.trace }),
    append: (event, opts) => appendEvent(nc, env.app, name, event, opts),
    startChild: (spec, opts) => startChild(nc, spec, opts),
    stopChild: (childName, opts) => stopChild(nc, childName, opts),
  };

  const initialStates: Record<string, unknown> = {};
  for (const hn of handlerNames) {
    const h = def.handlers[hn];
    initialStates[hn] = h.init ? await h.init(ctx) : undefined;
  }
  const mailbox = new Mailbox(mailboxLimitsFromEnv(), log);
  const bus = createEventBus(def, ctx, initialStates, log, mailbox);

  const onCast = (e: Envelope, slot: Slot): Promise<void> => bus.send({ op: e.op ?? "", payload: e.payload }, e.trace, slot);
  const routes: MailboxRoutes = {
    // A call to an event manager is answered with an error when its turn comes - v1 events are
    // async (a clear reply beats a silent timeout on the caller). No handler runs, so it is not a
    // processed message; a full mailbox answers it with "overloaded" instead, like any call.
    call: (e, respond, slot) =>
      void mailbox
        .enqueue(async () => {
          try {
            respond(encode(errReply(e, "events_async", "event manager is async: use cast, not call")));
          } finally {
            mailbox.release(slot);
          }
        })
        .catch((err) => log.error("answering a call failed", { op: e.op, err: String(err) })),
    cast: (e, slot) => void onCast(e, slot).catch((err) => log.error("event failed outside its handlers", { op: e.op, err: String(err) })),
  };

  // The subscriptions the manager reads its events from, and the durable reader; a drain stops
  // them first.
  const inbound: Subscription[] = [];
  let durableCasts: Promise<void> | undefined;
  if (durable) {
    inbound.push(subscribeMailbox(nc, subjects.call(env.app, name), mailbox, routes, log));
    inbound.push(subscribeVerb(nc, subjects.info(env.app, name), () => {})); // info is out-of-band; not an event yet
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
        await bus.drain();
        await def.terminate?.(e.op);
        await nc.drain();
        process.exit(0);
      }
    }
  })();

  // An event manager fans every event out to all handlers, so it declares no per-op contract; its
  // self-description carries only the version.
  startHeartbeat(nc, name, () => bus.snapshot(), () => (def.version ? { version: def.version } : {}));
  await startFencingIfSingleton(nc, name, log);
  await startLordLivenessFencing(nc, name, log);
}
