// The bounded mailbox of a thrall, mirroring the Go SDK's mailbox and the Python SDK's _Mailbox
// (DESIGN, AE-086). A thrall holds every message it has received and not yet finished; without a
// bound a flood grows that set until the process runs out of memory. The mailbox bounds it by a
// message count and a byte total (the count alone would let messages near max_payload hold
// gigabytes) and is the single point where a message from the bus is let in:
//
//   - admission: a message is admitted when the mailbox is empty (so a large one cannot get stuck),
//     or when it holds fewer than max messages and admitting it keeps the total within maxBytes;
//   - a call that is not admitted is answered at once with the retryable "overloaded" error and
//     never queued, executed, deduplicated or judged by the deadline gate; a cast is dropped;
//     both are counted and reported in the heartbeat;
//   - an admitted message holds its place until its handler has finished, failed, or the deadline
//     gate dropped it, so mailbox_depth is everything received and not yet done.
//
// Nothing waits in the library in front of the mailbox: nats.js hands a callback subscription each
// message synchronously while it parses the socket, and keeps no pending limit of its own, so the
// mailbox is the only buffer and mailbox_depth is exactly what it admitted. (sub.getPending() of a
// callback subscription is always 0 for the same reason, and nats_dropped_total is never reported.)
//
// The mailbox also owns the serialized queue - a promise chain on which handlers run one at a time,
// in admission order - shared by the GenServer thrall, the FSM and the event manager. A concurrent
// web thrall admits its calls through the same mailbox and runs them in a CallPool.

import type { Msg, NatsConnection, Subscription } from "nats";
import {
  decode,
  encode,
  overloadedReply,
  DEFAULT_MAILBOX_MAX,
  DEFAULT_MAILBOX_MAX_BYTES,
  ENV_MAILBOX_MAX,
  ENV_MAILBOX_MAX_BYTES,
  type Envelope,
  type HeartbeatMetrics,
} from "./envelope";
import type { Logger } from "./log";

// MailboxLimits bound a mailbox: at most max messages and maxBytes bytes of message data.
export interface MailboxLimits {
  max: number;
  maxBytes: number;
}

// mailboxLimitsFromEnv reads the limits once, when the thrall starts: AETHER_MAILBOX_MAX and
// AETHER_MAILBOX_MAX_BYTES, each when it is a positive integer, else the default. A lord injects
// only the values its manifest sets; a thrall otherwise inherits them from the lord's environment.
export function mailboxLimitsFromEnv(env: Record<string, string | undefined> = process.env): MailboxLimits {
  return {
    max: positiveInt(env[ENV_MAILBOX_MAX]) ?? DEFAULT_MAILBOX_MAX,
    maxBytes: positiveInt(env[ENV_MAILBOX_MAX_BYTES]) ?? DEFAULT_MAILBOX_MAX_BYTES,
  };
}

// positiveInt reads a limit from the environment (the mailbox limits, AETHER_MAX_DELIVER): ASCII
// decimal digits only, untrimmed and unsigned, the rule every SDK applies, so " 5" or "+5" falls back
// to the default here exactly as it does in Go and Python. A value beyond the safe integer range is
// ignored too; no limit comes near it.
export function positiveInt(raw: string | undefined): number | undefined {
  if (raw === undefined || !/^[0-9]+$/.test(raw)) return undefined;
  const n = Number(raw);
  return Number.isSafeInteger(n) && n > 0 ? n : undefined;
}

// Slot is the place one message holds in the mailbox, from its admission until it is finished.
// It is handed back to exactly one of finish, expire or release.
export interface Slot {
  readonly bytes: number;
  readonly admittedAt: number; // performance.now() at admission: the start of its latency sample
}

// Episode counts what one episode of a full mailbox turned away, for the line that closes it.
interface Episode {
  refused: number;
  dropped: number;
}

export class Mailbox {
  readonly max: number;
  readonly maxBytes: number;

  private depth = 0;
  private bytes = 0;
  private running = 0;
  private processed = 0;
  private expired = 0;
  private panics = 0; // handler crashes contained by a web thrall
  private lastMs = 0;
  private overloaded = 0;
  private dropped = 0;
  private poison = 0; // durable casts given up as poison
  private episode: Episode | undefined;

  // The serialized queue: tail settles when the last enqueued job has, and never rejects.
  private tail: Promise<void> = Promise.resolve();
  private vacancyWaiters: Array<() => void> = [];
  private isClosed = false;
  private readonly closing: Promise<void>;
  private signalClosed!: () => void;

  constructor(
    limits: MailboxLimits,
    private readonly log: Logger,
  ) {
    this.max = limits.max;
    this.maxBytes = limits.maxBytes;
    this.closing = new Promise((resolve) => (this.signalClosed = resolve));
  }

  // admit takes a place for a message of the given size if the admission rule lets it in, and
  // returns undefined when the mailbox is full. The caller then turns the message away with
  // refuse (a call) or drop (a cast).
  admit(bytes: number): Slot | undefined {
    if (this.depth > 0 && (this.depth >= this.max || this.bytes + bytes > this.maxBytes)) return undefined;
    return this.occupy(bytes);
  }

  // occupy takes a place without asking the admission rule, for what the mailbox must never turn
  // away: an FSM state timeout, and a durable cast already taken from its stream (the durable
  // reader takes only as many as there are vacancies, and nothing once the mailbox is closed; see
  // vacancies, whenVacant and close).
  occupy(bytes: number): Slot {
    this.depth++;
    this.bytes += bytes;
    return { bytes, admittedAt: performance.now() };
  }

  // refuse counts a call that was not admitted; its caller is answered with overloadedReply.
  refuse(): void {
    this.overloaded++;
    this.turnedAway().refused++;
  }

  // drop counts a cast (or a call nobody waits for) that was not admitted.
  drop(): void {
    this.dropped++;
    this.turnedAway().dropped++;
  }

  // turnedAway returns the current episode of a full mailbox, opening it - with the one warning
  // an episode gets - on the first message turned away.
  private turnedAway(): Episode {
    if (!this.episode) {
      this.episode = { refused: 0, dropped: 0 };
      this.log.warn(
        `mailbox full (${this.depth} messages, ${this.bytes} bytes; limit ${this.max} messages, ${this.maxBytes} bytes): refusing calls and dropping casts`,
      );
    }
    return this.episode;
  }

  // started marks the message's turn: it stops waiting and its handler runs. Paired with finish.
  started(): void {
    this.running++;
  }

  // finish ends a message whose handler ran (whatever its outcome): one processed message and a
  // latency sample measured from its admission.
  finish(slot: Slot): void {
    this.lastMs = performance.now() - slot.admittedAt;
    this.processed++;
    this.running--;
    this.release(slot);
  }

  // expire ends a call the deadline gate dropped unexecuted: neither processed nor a latency sample.
  expire(slot: Slot): void {
    this.expired++;
    this.release(slot);
  }

  // release gives a place back without counting the message as handled: one that could not be
  // decoded, or a call to an event manager, which no handler runs.
  release(slot: Slot): void {
    this.depth--;
    this.bytes -= slot.bytes;
    if (this.episode && this.depth <= Math.floor(this.max / 2)) {
      this.log.info(`mailbox recovered: refused ${this.episode.refused} calls and dropped ${this.episode.dropped} casts while full`);
      this.episode = undefined;
    }
    if (this.depth < this.max) this.wakeVacancyWaiters();
  }

  private wakeVacancyWaiters(): void {
    if (this.vacancyWaiters.length === 0) return;
    const waiters = this.vacancyWaiters;
    this.vacancyWaiters = [];
    for (const wake of waiters) wake();
  }

  // panicked counts a handler crash the thrall contained (the message itself still ends with finish).
  panicked(): void {
    this.panics++;
  }

  // poisoned counts a durable cast given up as poison after its last allowed handler start; the
  // durable reader gives its place back with release, no handler having run.
  poisoned(): void {
    this.poison++;
  }

  // vacancies is how many more messages the count limit admits right now; none once the mailbox
  // is closed.
  vacancies(): number {
    return this.isClosed ? 0 : Math.max(0, this.max - this.depth);
  }

  // whenVacant resolves once the mailbox holds fewer than max messages - at once if it already
  // does - or once it is closed, so a waiter is never left behind by a drain. For a durable
  // thrall, which takes casts from its stream only into vacant places.
  whenVacant(): Promise<void> {
    if (this.isClosed || this.depth < this.max) return Promise.resolve();
    return new Promise((resolve) => this.vacancyWaiters.push(resolve));
  }

  // close marks the end of reading: a drain closes the mailbox once it has stopped its
  // subscriptions, and from then on the durable reader takes nothing more from its stream. What the
  // mailbox already holds is finished as before (idle still resolves once it is). Idempotent.
  close(): void {
    if (this.isClosed) return;
    this.isClosed = true;
    this.signalClosed();
    this.wakeVacancyWaiters();
  }

  get closed(): boolean {
    return this.isClosed;
  }

  // whenClosed resolves once close has been called.
  whenClosed(): Promise<void> {
    return this.closing;
  }

  // enqueue runs job on the serialized queue once every job enqueued before it has settled; the
  // returned promise settles with the job. A job that rejects does not stop the queue.
  enqueue(job: () => Promise<void>): Promise<void> {
    const run = this.tail.then(job);
    this.tail = run.catch(() => {});
    return run;
  }

  // idle resolves once every job enqueued so far has settled. It never rejects.
  idle(): Promise<void> {
    return this.tail;
  }

  // snapshot is the heartbeat payload. Counters are omitted while zero, matching the Go omitempty
  // tags, so an idle thrall that never dropped or refused anything reports the shape it always did
  // plus mailbox_max, the scale its mailbox_depth is read against.
  snapshot(): HeartbeatMetrics {
    const m: HeartbeatMetrics = { mailbox_depth: this.depth, mailbox_latency_ms: this.lastMs, processed_total: this.processed };
    if (this.expired > 0) m.expired_total = this.expired;
    if (this.running > 0) m.in_flight = this.running;
    if (this.panics > 0) m.panics_total = this.panics;
    m.mailbox_max = this.max;
    if (this.overloaded > 0) m.overloaded_total = this.overloaded;
    if (this.dropped > 0) m.dropped_total = this.dropped;
    if (this.poison > 0) m.poison_total = this.poison;
    return m;
  }
}

// MailboxRoutes is where an admitted message goes: each route owns the slot it is given and hands
// it back (finish, expire or release) when the message is done.
export interface MailboxRoutes {
  call(e: Envelope, respond: (data: Uint8Array) => void, slot: Slot): void;
  cast(e: Envelope, slot: Slot): void;
}

// MailboxMsg is the part of a NATS message the mailbox reads.
export type MailboxMsg = Pick<Msg, "subject" | "data" | "reply" | "respond">;

// mailboxReceiver builds what a mailbox subscription does with each message: the verb is the last
// token of the subject (call or cast; anything else, such as info, is not mailbox traffic and is
// ignored), the size is the length of the data. Admission comes first, so a message turned away
// costs no decoding - except a refused call, whose envelope id the overloaded reply needs.
export function mailboxReceiver(mailbox: Mailbox, routes: MailboxRoutes, log: Logger): (msg: MailboxMsg) => void {
  return (msg) => {
    const verb = msg.subject.slice(msg.subject.lastIndexOf(".") + 1);
    if (verb !== "call" && verb !== "cast") return;
    const isCall = verb === "call" && Boolean(msg.reply);
    const slot = mailbox.admit(msg.data.length);
    if (!slot) {
      if (!isCall) {
        mailbox.drop();
        return;
      }
      mailbox.refuse();
      const e = decodeOrWarn(msg, log);
      if (e) msg.respond(encode(overloadedReply(e, mailbox.max, mailbox.maxBytes)));
      return;
    }
    const e = decodeOrWarn(msg, log);
    if (!e) {
      mailbox.release(slot);
      return;
    }
    if (verb === "call") routes.call(e, (data) => msg.respond(data), slot);
    else routes.cast(e, slot);
  };
}

function decodeOrWarn(msg: MailboxMsg, log: Logger): Envelope | undefined {
  try {
    return decode(msg.data);
  } catch (err) {
    log.warn("ignoring a message that is not an envelope", { subject: msg.subject, bytes: msg.data.length, err: String(err) });
    return undefined;
  }
}

// subscribeMailbox subscribes to subject with a callback that feeds every message through the
// mailbox's admission. The callback runs inside the client's protocol parser, so nothing may
// escape it: a failure is logged and the subscription carries on.
export function subscribeMailbox(
  nc: NatsConnection,
  subject: string,
  mailbox: Mailbox,
  routes: MailboxRoutes,
  log: Logger,
): Subscription {
  const receive = mailboxReceiver(mailbox, routes, log);
  return nc.subscribe(subject, {
    callback: (err, msg) => {
      if (err) {
        log.error("mailbox subscription failed", { subject, err: String(err) });
        return;
      }
      try {
        receive(msg);
      } catch (failure) {
        log.error("receiving a message failed", { subject: msg.subject, err: String(failure) });
      }
    },
  });
}
