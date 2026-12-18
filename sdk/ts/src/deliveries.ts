// The delivery ledger (DESIGN §13, AE-086): how a durable thrall recognizes a poison cast, one whose
// handler keeps ending the process (a crash, an OOM kill), and gives it up instead of crashing on it
// forever. Mirrors the Go SDK's deliveryLedger and the Python SDK's _DeliveryLedger.
//
// The server's own delivery count cannot tell: a fetch takes a batch, and when the process dies the
// server counts a delivery for every cast of the batch, the ones whose turn never came included. So
// the ledger counts what the server cannot see, the handler starts of a redelivered cast, in the KV
// bucket aether_deliveries under <app>.<name>.<stream sequence>:
//
//   - a first delivery touches no KV at all (its start goes uncounted), so the hot path is as before;
//   - a redelivered cast reads its count c (no key = 0). With c >= max_deliver - 1 it is poison: it is
//     terminated, its key deleted, counted (poison_total) and logged, and its handler does not run.
//     Otherwise c + 1 is written before its handler runs, and the key is deleted once it has run;
//   - a cast from the tail of a batch that was never started has a higher delivery count but no key,
//     so it is counted only from its first real start: an innocent cast is never given up for the
//     crashes of the poison cast ahead of it. A poison cast gets at most max_deliver real starts.
//
// The ledger never drops anything it cannot vouch for: when the bucket can be neither opened nor
// created, it is off (one warning at startup), and when the KV fails on a cast, the handler runs
// without a count (one warning per episode of failures).

import { StorageType, type DeliveryInfo, type KV, type NatsConnection } from "nats";
import { jetstreamOf } from "./connection";
import { DEFAULT_MAX_DELIVER, ENV_MAX_DELIVER } from "./envelope";
import { positiveInt } from "./mailbox";
import { subjects } from "./subjects";
import type { Logger } from "./log";

// The ledger's keys outlive a cast only when its process dies between the handler and the deletion
// (or the deletion fails); the bucket's max age clears those orphans.
const deliveryLedgerMaxAgeMs = 24 * 60 * 60 * 1000;

// maxDeliverFromEnv reads AETHER_MAX_DELIVER once, when the thrall starts: how many handler starts a
// durable cast gets before it is given up as poison, when it is a positive integer (the rule of the
// mailbox limits), else DEFAULT_MAX_DELIVER. max_deliver = 1 gives up every cast that did not succeed
// at the first attempt, including an innocent one from the tail of a batch whose process died.
export function maxDeliverFromEnv(env: Record<string, string | undefined> = process.env): number {
  return positiveInt(env[ENV_MAX_DELIVER]) ?? DEFAULT_MAX_DELIVER;
}

// Attempt is what the ledger decided about a durable cast whose turn has come. end deletes the cast's
// key when the attempt holds one, and does nothing otherwise; it may be called more than once and
// never rejects.
//   - poison: false - run the handler, then end the attempt once the cast is acknowledged (an
//     escalating handler ends it before its synchronous acknowledgement).
//   - poison: true - the cast is poison after starts handler starts: terminate it, end the attempt,
//     and do not run the handler.
export type Attempt =
  | { readonly poison: false; readonly end: () => Promise<void> }
  | { readonly poison: true; readonly starts: number; readonly end: () => Promise<void> };

// A delivery the ledger does not count: a first delivery, or a redelivery it could not count.
const uncounted: Attempt = { poison: false, end: () => Promise.resolve() };

// openDeliveryLedger opens the ledger bucket, creating it when it is missing (a lord that predates
// the ledger provisions none), with the config the lord gives it: file storage, history 1, max age
// 24 h. An existing bucket is used as it is. It never rejects: a bucket that can be neither opened
// nor created leaves the ledger off, with one warning.
export async function openDeliveryLedger(
  nc: NatsConnection,
  app: string,
  name: string,
  maxDeliver: number,
  log: Logger,
): Promise<DeliveryLedger> {
  let kv: KV | undefined;
  try {
    kv = await jetstreamOf(nc).views.kv(subjects.deliveryBucket, {
      storage: StorageType.File,
      history: 1,
      ttl: deliveryLedgerMaxAgeMs,
    });
  } catch (err) {
    log.warn("delivery ledger unavailable: durable casts are never given up as poison", {
      bucket: subjects.deliveryBucket,
      err: String(err),
    });
  }
  return new DeliveryLedger(kv, app, name, maxDeliver, log);
}

export class DeliveryLedger {
  // failing is set by the first KV failure of an episode, which is the one warned about, and cleared
  // by the next KV operation that succeeds.
  private failing = false;

  constructor(
    private readonly kv: KV | undefined, // undefined: the ledger is off
    private readonly app: string,
    private readonly name: string,
    readonly maxDeliver: number,
    private readonly log: Logger,
  ) {}

  // begin decides about a cast whose turn has come, before its handler runs (see Attempt). It never
  // rejects: whatever the ledger cannot read or write, it lets run.
  async begin(msg: { info: Pick<DeliveryInfo, "deliveryCount" | "streamSequence"> }): Promise<Attempt> {
    const { deliveryCount, streamSequence } = msg.info;
    if (this.kv === undefined || deliveryCount <= 1) return uncounted;
    const kv = this.kv;
    const key = `${this.app}.${this.name}.${streamSequence}`;
    try {
      const starts = await this.read(kv, key);
      const end = once(() => this.forget(kv, key));
      if (starts >= this.maxDeliver - 1) {
        this.recovered();
        return { poison: true, starts: starts + 1, end };
      }
      await kv.put(key, String(starts + 1));
      this.recovered();
      return { poison: false, end };
    } catch (err) {
      this.failed(err);
      return uncounted;
    }
  }

  // read is the number of handler starts recorded for key: 0 when there is none (a deleted key reads
  // as a delete marker) or when the value is not a count.
  private async read(kv: KV, key: string): Promise<number> {
    const entry = await kv.get(key);
    if (entry === null || entry.operation !== "PUT") return 0;
    const value = entry.string();
    const starts = /^[0-9]+$/.test(value) ? Number(value) : Number.NaN;
    if (Number.isSafeInteger(starts)) return starts;
    this.log.warn("ignoring a delivery ledger entry that is not a count", { bucket: subjects.deliveryBucket, key, value });
    return 0;
  }

  private async forget(kv: KV, key: string): Promise<void> {
    try {
      await kv.delete(key);
    } catch (err) {
      // Harmless: the key belongs to a cast that is gone, and the bucket's max age clears it.
      this.log.debug("deleting a delivery ledger entry failed; it expires on its own", { bucket: subjects.deliveryBucket, key, err: String(err) });
    }
  }

  private failed(err: unknown): void {
    if (this.failing) return;
    this.failing = true;
    this.log.warn("delivery ledger unreachable: redelivered durable casts run without counting their handler starts", {
      bucket: subjects.deliveryBucket,
      err: String(err),
    });
  }

  private recovered(): void {
    this.failing = false;
  }
}

// once wraps run so that it runs on the first call only; every call returns that first run's promise.
function once(run: () => Promise<void>): () => Promise<void> {
  let ran: Promise<void> | undefined;
  return () => (ran ??= run());
}
