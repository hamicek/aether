// How the SDK builds a thrall's Ctx and cuts from it the one each handler gets. See Ctx in thrall.ts
// for what a thrall may keep. Internal: index.ts does not export it.

import type { NatsConnection } from "nats";
import { cast, castConfirmed, ctxCall, orNewTrace, startChild, stopChild } from "./client";
import { linksOf } from "./connection";
import { setMessageDeadline } from "./deadline";
import { fenceConfigFromEnv } from "./fencing";
import { unknownCaller, type Identity } from "./identity";
import type { Logger } from "./log";
import { appendEvent } from "./rebuild";
import type { Ctx } from "./thrall";

// Senders are the functions of a Ctx that send on behalf of its message. Each reads the trace of the
// Ctx it was made for, so copying them to another Ctx would send under the wrong trace.
type Senders = Pick<Ctx, "call" | "cast" | "castConfirmed">;

function sendersFor(ctx: Pick<Ctx, "trace">): Senders {
  return {
    call: (target, op, payload = {}, opts = {}) => ctxCall(ctx, target, op, payload, opts),
    cast: (target, op, payload = {}, opts = {}) => cast(target, op, payload, { ...opts, trace: ctx.trace }),
    castConfirmed: (target, op, payload = {}, opts = {}) => castConfirmed(target, op, payload, { ...opts, trace: ctx.trace }),
  };
}

// ownSenders holds the senders newCtx gave each Ctx it built. It tells them from a function that init
// put in their place, and a Ctx of the SDK's from one a user built (a double passed to createEventBus).
const ownSenders = new WeakMap<Ctx, Senders>();

// newCtx builds the thrall's own Ctx, the one init gets. It belongs to no message.
export function newCtx(nc: NatsConnection, app: string, name: string, log: Logger): Ctx {
  const { bus, app: connection } = linksOf(nc);
  const fields: Omit<Ctx, keyof Senders> = {
    nats: connection,
    name,
    app,
    log,
    trace: "",
    msgId: "",
    caller: unknownCaller,
    singletonEpoch: fenceConfigFromEnv()?.epoch ?? 0,
    append: (event, opts) => appendEvent(bus, app, name, event, opts),
    startChild: (spec, opts) => startChild(bus, spec, opts),
    stopChild: (childName, opts) => stopChild(bus, childName, opts),
  };
  const senders = sendersFor(fields);
  const ctx = Object.assign(fields, senders);
  ownSenders.set(ctx, senders);
  return ctx;
}

// MessageInfo is what a handler's Ctx says about the message it handles.
export interface MessageInfo {
  trace?: string; // absent or empty: a fresh one is minted
  msgId?: string; // absent for what is not a command: a timer, an event
  deadline?: number; // of a call only; nobody waits for anything else
  caller?: Identity; // absent for what nobody sent: a timer
}

// messageCtx returns the Ctx for the handler of one message: a copy of base that describes the
// message and whose senders carry its trace. The copy is what keeps messages apart from each other
// and from the Ctx that init may have kept. A sender that init replaced stays as init left it.
//
// A Ctx the SDK did not build is not copied but described in place: the SDK cannot know what a copy
// would lose (the methods of a class, a function that reads the object it was written for).
export function messageCtx(base: Ctx, message: MessageInfo): Ctx {
  const own = ownSenders.get(base);
  const ctx = own ? { ...base } : base;
  ctx.trace = orNewTrace(message.trace);
  ctx.msgId = message.msgId ?? "";
  ctx.caller = message.caller ?? unknownCaller;
  setMessageDeadline(ctx, message.deadline);
  if (own) {
    const senders = sendersFor(ctx);
    if (base.call === own.call) ctx.call = senders.call;
    if (base.cast === own.cast) ctx.cast = senders.cast;
    if (base.castConfirmed === own.castConfirmed) ctx.castConfirmed = senders.castConfirmed;
  }
  return ctx;
}
