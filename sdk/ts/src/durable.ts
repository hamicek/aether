// The durable mailbox reader (DESIGN §13, AE-086): how a durable thrall takes the casts captured in
// its JetStream stream into its bounded mailbox, mirroring the Go SDK's consumeDurableCast and the
// Python SDK's _cast_pull_loop.
//
// It is a fetch loop rather than consume(): consume() keeps casts in a buffer of its own, where
// they hold no place in the mailbox and cannot be reported as in progress, so a slow handler let
// the casts behind it outlive their AckWait and be delivered a second time.

import { AckPolicy, DeliverPolicy, millis, nanos, type Consumer, type NatsConnection } from "nats";
import { jetstreamManagerOf, jetstreamOf, NoStorageError } from "./connection";
import type { Envelope } from "./envelope";
import { ForeignMessageError, openMessage, ownerOf, parseFrom, receiveOn, type Opened } from "./identity";
import { subjects } from "./subjects";
import { maxDeliverFromEnv, openDeliveryLedger } from "./deliveries";
import type { Logger } from "./log";
import type { Mailbox, Slot } from "./mailbox";
import { Puller, type StreamMessage } from "./pull";

// Durable consumer config (mirrors the Go/Python SDKs). ack_wait bounds how long a delivered but
// unacknowledged cast may sit before the server redelivers it; max_ack_pending caps the casts
// handed out and not yet acknowledged. Both apply only when the consumer is first created: an
// existing one (it survived a crash, or an operator made it) keeps its config, and the reader
// reports progress against that consumer's own ack_wait.
const durableAckWaitMs = 30_000;
const durableMaxAckPending = 512;

// One fetch asks for at most this many casts, and never for more than the mailbox has room for.
const durableBatchSize = 128;
// How long one fetch waits for the first cast, at most. It ends as soon as there is one, so this adds no latency:
// it only spaces the pull requests of an idle thrall, and closing the mailbox cuts it short.
const durableFetchTimeoutMs = 5_000;
// The pause after a failed fetch before the next one, so a missing consumer does not spin.
const durableRetryMs = 1_000;

// DurableCastHandler runs one durable cast that holds slot in the mailbox. It owns the slot, as a
// mailbox route does, and settles once the cast's handler has run. ackDurable acknowledges the
// cast and waits for the server; a handler that escalates calls it before the process exits, so
// the poison cast is not redelivered into a crash loop.
export type DurableCastHandler = (e: Envelope, slot: Slot, ackDurable: () => Promise<void>) => Promise<void>;

// consumeDurableCast reads the thrall's casts from its durable JetStream consumer, with explicit
// ack, into mailbox. While the thrall is down, casts accumulate in the stream (the lord created
// it) and are drained on its return. At-least-once -> handlers must be idempotent.
//
//   - Casts are taken only into the room the mailbox has: a fetch asks for min(128, room), where
//     room counts the free places and, once the reader knows how large its casts run (the largest
//     of its previous batch), no more of that size than fit in the free bytes (see Mailbox.room).
//     It also asks for no more bytes than the server can send at once (see pull.ts).
//     With no room the loop waits for the mailbox to change. Every cast holds its place from the
//     moment it is taken, so mailbox_depth and the bytes count the whole batch, and a backlog of
//     large casts leaves the byte limit to the calls that arrive while it drains.
//   - The casts are handed to onCast one at a time in delivery order, each acknowledged after its
//     handler, exactly as before.
//   - When a redelivered cast's turn comes, the delivery ledger (deliveries.ts) counts the start of
//     its handler, and a cast whose handler has already started maxDeliver times without finishing
//     (it kept ending the process) is given up as poison instead: terminated, logged, counted in
//     poison_total, its handler not run. maxDeliver comes from AETHER_MAX_DELIVER by default.
//   - Every cast taken and not yet acknowledged, waiting or in its handler, is reported to the
//     server as in progress every AckWait/3, so no cast this process holds is redelivered however
//     long the handlers before it take.
//   - Closing the mailbox (a drain) stops it: no further fetch, the cast whose turn has come
//     finishes and is acknowledged, and the casts behind it give their places back unprocessed and
//     unacknowledged - the server delivers them again after AckWait, to the next process. Working
//     through up to a whole batch would outlast the lord's grace period, and a durable cast left
//     unfinished is not lost.
//
// The returned promise resolves once the loop has stopped: after a drain, or when the connection
// closes. It rejects only when the consumer cannot be reached at all.
export async function consumeDurableCast(
  nc: NatsConnection,
  app: string,
  name: string,
  mailbox: Mailbox,
  log: Logger,
  onCast: DurableCastHandler,
  maxDeliver: number = maxDeliverFromEnv(),
): Promise<void> {
  const consumer = await attachConsumer(nc, app, name);
  const ledger = await openDeliveryLedger(nc, app, name, maxDeliver, log);
  const ackWait = await ackWaitMs(consumer, log);
  const taken = new TakenCasts(mailbox, log, ackWait);
  // A cast is not reported as in progress until its fetch resolves: a fetch as long as the AckWait would
  // let the first casts of a batch expire on their way in.
  const fetchTimeout = Math.min(durableFetchTimeoutMs, ackWait / 3);
  const identified = ownerOf(nc) !== undefined;
  const stopping = () => mailbox.closed || nc.isClosed();

  // Closing the puller cuts a fetch in progress short the moment the loop is to stop, so an idle
  // durable thrall drains at once instead of waiting out the fetch.
  const casts = new Puller(nc, subjects.stream(app, name), name);
  void mailbox.whenClosed().then(() => casts.close());
  void nc.closed().then(() => casts.close());

  // take runs ahead of the handlers: it fetches into the mailbox's room while they work through
  // what it has taken, so the next batch is on its way before the last one is done. The size of a
  // batch is chosen when it is asked for; a cast that arrives in it takes its place whatever the
  // mailbox holds by then, since the server has handed it over already.
  const take = async (): Promise<void> => {
    let largest = 0; // the largest cast of the previous batch; 0 until one has arrived
    while (!stopping()) {
      const batchSize = Math.min(durableBatchSize, mailbox.room(largest));
      if (batchSize === 0) {
        // Full by count or by bytes, so something is held: only its release, or a drain, changes
        // that. A closed connection is seen once the held messages are done.
        await mailbox.whenReleased();
        continue;
      }
      try {
        const batch = await casts.fetch(batchSize, fetchTimeout);
        if (stopping()) break; // what arrived by then is left unacknowledged for redelivery
        for (const msg of batch) taken.take(msg);
        // A batch that brought nothing tells nothing new.
        if (batch.length > 0) largest = Math.max(...batch.map((msg) => msg.data.length));
      } catch (err) {
        if (stopping()) break;
        log.warn("fetching durable casts failed; retrying", { err: String(err) });
        await Promise.race([pause(durableRetryMs), mailbox.whenClosed(), nc.closed()]);
      }
    }
    taken.close();
  };

  const handOver = async (): Promise<void> => {
    for (let cast = await taken.next(); cast; cast = await taken.next()) {
      await handle(cast);
    }
  };

  // handle runs one cast and only then acknowledges it (at-least-once, in delivery order), unless
  // the ledger finds it poison.
  const handle = async ({ msg, slot }: TakenCast): Promise<void> => {
    let opened: Opened;
    try {
      opened = openMessage(identified, parseFrom(msg.subject), msg.data);
    } catch (err) {
      // Not an envelope, or not what its subject says: no handler can ever take it, so it is
      // acknowledged rather than redelivered.
      const why = err instanceof ForeignMessageError ? "message dropped: it is not what its subject says" : "ignoring a durable cast that is not an envelope";
      log.warn(why, { seq: msg.seq, bytes: msg.data.length, err: String(err) });
      mailbox.release(slot);
      acknowledge(msg);
      return;
    }
    const { e } = opened;
    slot.caller = opened.caller;
    const attempt = await ledger.begin(msg);
    if (attempt.poison) {
      await giveUp(msg, e, slot, attempt.starts, attempt.end);
      return;
    }
    try {
      // An escalating handler ends the attempt before its synchronous acknowledgement: the process
      // exits right after it.
      await onCast(e, slot, async () => {
        await attempt.end();
        await msg.ackSync();
      });
    } catch (err) {
      // onCast answers its handler's failures itself; this one happened outside the handler.
      log.error("handling a durable cast failed outside its handler", { op: e.op, trace: e.trace, err: String(err) });
    }
    acknowledge(msg);
    await attempt.end();
  };

  // giveUp ends a poison cast unhandled: terminated (on a WorkQueue stream, removed), its ledger key
  // deleted, counted and logged. Should the termination itself fail (the connection is gone), the
  // key stays, so the cast is given up at once when it comes back.
  const giveUp = async (msg: StreamMessage, e: Envelope, slot: Slot, starts: number, end: () => Promise<void>): Promise<void> => {
    try {
      msg.term();
    } catch (err) {
      log.warn("terminating a poison durable cast failed; the server will deliver it again", { seq: msg.seq, err: String(err) });
      mailbox.release(slot);
      taken.settle(msg);
      return;
    }
    await end();
    mailbox.poisoned();
    mailbox.release(slot);
    taken.settle(msg);
    log.error(`durable cast given up as poison after ${starts} handler starts (max_deliver ${ledger.maxDeliver})`, {
      op: e.op ?? "",
      id: e.id ?? "",
      trace: e.trace ?? "",
      stream_seq: msg.info.streamSequence,
      deliveries: msg.info.deliveryCount,
    });
  };

  const acknowledge = (msg: StreamMessage): void => {
    try {
      msg.ack();
    } catch (err) {
      log.warn("acknowledging a durable cast failed; the server will deliver it again", { seq: msg.seq, err: String(err) });
    } finally {
      taken.settle(msg);
    }
  };

  await Promise.all([take(), handOver()]);
}

// readDurableCasts runs a thrall's durable reader (see consumeDurableCast). A consumer it cannot
// reach is logged, as the Go SDK logs it and returns: the thrall carries on with its calls but reads
// no durable casts until it is restarted. The returned promise never rejects, so a drain that awaits
// it still reaches its exit, and no unhandled rejection ends the process in the meantime.
//
// nc is the connection the thrall reads its own streams over, undefined when the lord gave it no key to one.
export function readDurableCasts(
  nc: NatsConnection | undefined,
  app: string,
  name: string,
  mailbox: Mailbox,
  log: Logger,
  onCast: DurableCastHandler,
): Promise<void> {
  const reading = nc ? consumeDurableCast(nc, app, name, mailbox, log, onCast) : Promise.reject(new NoStorageError());
  return reading.catch((err) => {
    log.error("the durable consumer cannot be reached; no durable casts are read until a restart", { err: String(err) });
  });
}

// attachConsumer creates the thrall's durable consumer, or attaches to the one that already exists
// (it survived the thrall's crash) with its config as it is. With an identity the lord has created it and
// the thrall may not: a consumer can be told to deliver anywhere in the account of its stream.
async function attachConsumer(nc: NatsConnection, app: string, name: string): Promise<Consumer> {
  const stream = subjects.stream(app, name);
  if (ownerOf(nc)) return jetstreamOf(nc).consumers.get(stream, name);
  const jsm = await jetstreamManagerOf(nc);
  try {
    await jsm.consumers.add(stream, {
      durable_name: name,
      ack_policy: AckPolicy.Explicit,
      filter_subject: receiveOn.casts(nc, app, name),
      deliver_policy: DeliverPolicy.All,
      ack_wait: nanos(durableAckWaitMs),
      max_ack_pending: durableMaxAckPending,
    });
  } catch {
    // the durable consumer already exists - attach to it as it is
  }
  return jetstreamOf(nc).consumers.get(stream, name);
}

// ackWaitMs is the consumer's own AckWait: the one it was created with, which need not be ours.
// When it cannot be read, the default it was most likely created with.
async function ackWaitMs(consumer: Consumer, log: Logger): Promise<number> {
  try {
    const ackWait = (await consumer.info(true)).config.ack_wait;
    if (ackWait && ackWait > 0) return millis(ackWait);
  } catch (err) {
    log.warn("reading the durable consumer's ack wait failed; assuming the default", { ack_wait_ms: durableAckWaitMs, err: String(err) });
  }
  return durableAckWaitMs;
}

function pause(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

// TakenCast is a cast taken from the stream, with the place it holds in the mailbox.
interface TakenCast {
  readonly msg: StreamMessage;
  readonly slot: Slot;
}

// TakenCasts are the casts a durable thrall has taken from its stream and not yet acknowledged.
// Those still waiting for their turn form a queue in delivery order; each holds its place in the
// mailbox from the moment it is taken. While any is unacknowledged, a ticker reports them all to
// the server as in progress every ackWait/3, the cast in its handler included, so the server keeps
// them with this process. An idle thrall has no ticker.
class TakenCasts {
  private readonly waiting: TakenCast[] = [];
  private readonly unacked = new Set<StreamMessage>();
  private ticker: ReturnType<typeof setInterval> | undefined;
  private wakeNext: (() => void) | undefined;
  private closed = false;

  constructor(
    private readonly mailbox: Mailbox,
    private readonly log: Logger,
    private readonly ackWaitMs: number,
  ) {}

  // take queues a cast just taken from the stream: it holds its place in the mailbox from now on.
  take(msg: StreamMessage): void {
    this.waiting.push({ msg, slot: this.mailbox.occupy(msg.data.length) });
    this.unacked.add(msg);
    this.ticker ??= setInterval(() => this.reportInProgress(), this.ackWaitMs / 3);
    this.wake();
  }

  // next resolves with the cast whose turn has come, once there is one, and with undefined once the
  // mailbox or the queue is closed: from a drain on, no cast is handed over, even one already taken.
  async next(): Promise<TakenCast | undefined> {
    while (this.waiting.length === 0 && !this.ended()) {
      await new Promise<void>((resolve) => (this.wakeNext = resolve));
    }
    return this.ended() ? undefined : this.waiting.shift();
  }

  // settle ends a cast that has been acknowledged (or whose acknowledgement failed): it is no
  // longer reported as in progress.
  settle(msg: StreamMessage): void {
    this.unacked.delete(msg);
    if (this.unacked.size === 0 && this.ticker !== undefined) {
      clearInterval(this.ticker);
      this.ticker = undefined;
    }
  }

  // close ends the queue: the casts still waiting give their places back without being handled or
  // acknowledged, and next resolves with undefined from now on. The cast already handed over is
  // still reported as in progress until it is settled.
  close(): void {
    this.closed = true;
    for (const { msg, slot } of this.waiting.splice(0)) {
      this.mailbox.release(slot);
      this.settle(msg);
    }
    this.wake();
  }

  private ended(): boolean {
    return this.closed || this.mailbox.closed;
  }

  private wake(): void {
    const wake = this.wakeNext;
    this.wakeNext = undefined;
    wake?.();
  }

  private reportInProgress(): void {
    for (const msg of this.unacked) {
      try {
        msg.working();
      } catch (err) {
        this.log.debug("reporting a durable cast in progress failed", { seq: msg.seq, err: String(err) });
      }
    }
  }
}
