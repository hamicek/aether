// How the SDK builds a thrall's Ctx and cuts from it the one each handler gets. See Ctx in thrall.ts
// for what a thrall may keep. Internal: index.ts does not export it.

import type { NatsConnection } from "nats";
import { cast, castConfirmed, ctxCall, orNewTrace, startChild, stopChild } from "./client";
import { setMessageDeadline } from "./deadline";
import { fenceConfigFromEnv } from "./fencing";
import type { Logger } from "./log";
import { appendEvent } from "./rebuild";
import type { Ctx } from "./thrall";

// Senders are the functions of a Ctx that send on behalf of its message. Each reads the trace of the
// Ctx it was made for, so copying them to another Ctx would send under the wrong trace.
type Senders = Pick<Ctx, "call" | "cast" | "castConfirmed">;

// sdkCtxs are the Ctx objects that newCtx built, whose senders are the SDK's own. One that a user built
// (a double passed to createEventBus) is not among them, and its senders are left as they are.
const sdkCtxs = new WeakSet<Ctx>();

// withSenders completes ctx with senders of its own.
function withSenders(ctx: Omit<Ctx, keyof Senders>): Ctx {
  const senders: Senders = {
    call: (target, op, payload = {}, opts = {}) => ctxCall(ctx, target, op, payload, opts),
    cast: (target, op, payload = {}, opts = {}) => cast(target, op, payload, { ...opts, trace: ctx.trace }),
    castConfirmed: (target, op, payload = {}, opts = {}) => castConfirmed(target, op, payload, { ...opts, trace: ctx.trace }),
  };
  return Object.assign(ctx, senders);
}

// newCtx builds the thrall's own Ctx, the one init gets. It belongs to no message.
export function newCtx(nc: NatsConnection, app: string, name: string, log: Logger): Ctx {
  const ctx = withSenders({
    nats: nc,
    name,
    app,
    log,
    trace: "",
    msgId: "",
    singletonEpoch: fenceConfigFromEnv()?.epoch ?? 0,
    append: (event, opts) => appendEvent(nc, app, name, event, opts),
    startChild: (spec, opts) => startChild(nc, spec, opts),
    stopChild: (childName, opts) => stopChild(nc, childName, opts),
  });
  sdkCtxs.add(ctx);
  return ctx;
}

// MessageInfo is what a handler's Ctx says about the message it handles.
export interface MessageInfo {
  trace?: string; // absent or empty: a fresh one is minted
  msgId?: string; // absent for what is not a command: a timer, an event
  deadline?: number; // of a call only; nobody waits for anything else
}

// messageCtx returns the Ctx for the handler of one message: a copy of base that describes the
// message and whose senders carry its trace. The copy is what keeps messages apart from each other
// and from the Ctx that init may have kept.
export function messageCtx(base: Ctx, message: MessageInfo): Ctx {
  const copy: Ctx = { ...base, trace: orNewTrace(message.trace), msgId: message.msgId ?? "" };
  const ctx = sdkCtxs.has(base) ? withSenders(copy) : copy;
  setMessageDeadline(ctx, message.deadline);
  return ctx;
}
