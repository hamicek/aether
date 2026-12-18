// Event-sourced rebuild for the TS SDK, mirroring the Go SDK: a thrall appends domain events to
// its retention event log and, in init, rebuilds state by replaying that log through a fold
// ("log is truth, state is a projection"). The event log is a separate retention stream
// (provisioned opt-in by the lord), independent of the WorkQueue durable mailbox. At-least-once
// + replay -> the fold must be idempotent.

import { type NatsConnection, type JsMsg, type ConsumerInfo, JSONCodec, AckPolicy, DeliverPolicy } from "nats";
import { jetstreamManagerOf, jetstreamOf } from "./connection";
import { checkReplay } from "./identity";
import { pullMaxBytes } from "./pull";
import { subjects } from "./subjects";
import type { Ctx } from "./thrall";

const jc = JSONCodec();

// How long a replay waits for the next message before it asks the replay consumer whether
// anything is left. The consumer delivers a stored log back to back, so a gap this long means
// either the log has no more events (purged or cut short during the replay) or delivery stopped
// (connection stalled, consumer gone); without this watchdog consume() would wait forever.
const REPLAY_IDLE_TIMEOUT_MS = 5_000;

// AppendOpts configures a single append.
//
// dedupKey deduplicates the event within the event-log stream's duplicate window: two appends
// with the same key land as one message (via Nats-Msg-Id). By default the second append still
// resolves, which is what the command-key pattern relies on (a redelivered command is a no-op).
//
// rejectDuplicate makes such a dropped duplicate an error instead: the append rejects with
// DuplicateAppendError, for callers that advance their own state by what they wrote and must
// know the log did not store it. It only matters together with dedupKey; without a key no
// append is ever a duplicate.
export type AppendOpts = { dedupKey?: string; rejectDuplicate?: boolean };

// DuplicateAppendError is thrown by an append with rejectDuplicate whose dedupKey was already
// in the stream's duplicate window: the stream dropped the event, the log holds the first one.
export class DuplicateAppendError extends Error {
  constructor(
    readonly stream: string,
    readonly dedupKey: string,
  ) {
    super(`append to ${stream}: dedup key "${dedupKey}" is a duplicate within the duplicate window, the event was not stored`);
    this.name = "DuplicateAppendError";
  }
}

// ReplayIncompleteError is thrown by rebuild when the replay stops before the end of the log
// (delivery stalled with events still to deliver, the replay consumer vanished, reading failed).
// Returning the state folded so far would pass a partial projection off as the whole log, so
// rebuild fails instead; a thrall whose init fails is restarted by its supervisor and replays
// again. replayedSeq is the sequence of the last event folded (0 if none), lastSeq the end of the
// log when the replay started.
export class ReplayIncompleteError extends Error {
  constructor(
    readonly stream: string,
    readonly replayedSeq: number,
    readonly lastSeq: number,
    reason: string,
    options?: ErrorOptions,
  ) {
    super(`event log ${stream}: replay incomplete, replayed up to seq ${replayedSeq} of ${lastSeq}: ${reason}`, options);
    this.name = "ReplayIncompleteError";
  }
}

// appendEvent persists a domain event to a thrall's event log (a JetStream publish that waits
// for the stream ack, so it is durable). Wired onto ctx.append by start()/startFSM(). Pass
// opts.dedupKey to deduplicate the event within the stream's duplicate window, and additionally
// opts.rejectDuplicate to reject with DuplicateAppendError when the stream dropped it as one.
export async function appendEvent(
  nc: NatsConnection,
  app: string,
  name: string,
  event: unknown,
  opts?: AppendOpts,
): Promise<void> {
  const js = jetstreamOf(nc);
  const dedupKey = opts?.dedupKey;
  const ack = await js.publish(subjects.eventLog(app, name), jc.encode(event), dedupKey ? { msgID: dedupKey } : undefined);
  if (dedupKey && opts?.rejectDuplicate && ack.duplicate) {
    throw new DuplicateAppendError(ack.stream, dedupKey);
  }
}

// rebuild reconstructs state by replaying the event log in order from the beginning. Call it
// from init: it reads every persisted event (DeliverAll) into fold, starting from `initial`,
// and returns the reconstructed state. An empty log, or one whose retention purged every
// event, yields `initial`; deleted events are skipped, including a deleted tail. The fold must
// be idempotent (the log is at-least-once).
//
// When no message arrives for 5 s, rebuild asks the replay consumer whether anything is left: a
// log purged (or cut short) during the replay has nothing left, and the replay is complete. A
// replay that stops before the end of the log rejects with ReplayIncompleteError rather than
// resolving with partial state: no message for 5 s while events are still left to deliver, events
// lost on the way because the connection broke, the replay consumer deleted, or reading the log
// failing. An error thrown by fold propagates unchanged.
export async function rebuild<S>(
  ctx: Ctx,
  initial: S,
  fold: (event: unknown, state: S) => Promise<S> | S,
): Promise<S> {
  return replayEventLog(ctx, initial, fold, REPLAY_IDLE_TIMEOUT_MS);
}

// replayEventLog is rebuild with the idle timeout as a parameter, so tests can exercise the
// watchdog without waiting the production 5 s. Internal: index.ts does not export it.
export async function replayEventLog<S>(
  ctx: Ctx,
  initial: S,
  fold: (event: unknown, state: S) => Promise<S> | S,
  idleTimeoutMs: number,
): Promise<S> {
  const nc = ctx.nats;
  checkReplay(nc);
  const stream = subjects.eventLogStream(ctx.app, ctx.name);
  const jsm = await jetstreamManagerOf(nc);
  let last = 0;
  let stored = 0;
  try {
    const info = await jsm.streams.info(stream);
    last = info.state.last_seq;
    stored = info.state.messages;
  } catch (err) {
    throw new Error(`event log stream ${stream} (is event_log enabled?): ${String(err)}`);
  }
  // Nothing to replay: an empty log, or one whose retention has purged every message.
  if (last === 0 || stored === 0) return initial;

  // Ephemeral consumer over the whole log.
  const ci = await jsm.consumers.add(stream, {
    ack_policy: AckPolicy.None,
    deliver_policy: DeliverPolicy.All,
    inactive_threshold: 30_000_000_000, // 30s in ns; the ephemeral consumer self-cleans
  });
  // The log emptied between the stream info and the consumer (purged or deleted meanwhile).
  if (replayDrained(ci, 0)) return initial;
  const js = jetstreamOf(nc);
  const consumer = await js.consumers.get(stream, ci.name);

  // consume() delivers available messages as they arrive (no waiting for a batch count, unlike
  // fetch), so replay is fast for any size; it never ends on its own, so the replay stops at the
  // end of the log and a watchdog bounds every wait for the next message.
  // abort_on_missing_resource: this consumer is never restored, so losing it must end the replay
  // with an error instead of waiting for the consumer to come back.
  const iter = await consumer.consume({ max_bytes: pullMaxBytes(nc), abort_on_missing_resource: true });
  const messages = iter[Symbol.asyncIterator]();
  let state = initial;
  let seq = 0; // stream sequence of the last folded event
  let delivered = 0; // consumer (delivery) sequence of the last folded event
  let idle = false;
  try {
    for (;;) {
      const watchdog = setTimeout(() => {
        idle = true;
        iter.stop();
      }, idleTimeoutMs);
      let next: IteratorResult<JsMsg>;
      try {
        next = await messages.next();
      } catch (err) {
        throw new ReplayIncompleteError(stream, seq, last, `reading the log failed: ${String(err)}`, { cause: err });
      } finally {
        clearTimeout(watchdog);
      }
      if (next.done) {
        if (!idle) throw new ReplayIncompleteError(stream, seq, last, "the replay consumer stopped delivering");
        // Nothing arrived in time. A log purged, or whose remaining tail was deleted, during the
        // replay has nothing left to deliver, although the pending count of the events already
        // delivered still counted the removed ones: the consumer knows which it is. The check
        // gets the same time budget, so a stalled server cannot hold the replay any longer.
        const waited = `no message for ${idleTimeoutMs} ms`;
        let info: ConsumerInfo;
        try {
          const checker = await nc.jetstreamManager({ timeout: idleTimeoutMs, checkAPI: false });
          info = await checker.consumers.info(stream, ci.name);
        } catch (err) {
          const reason = `${waited}, and the replay consumer could not be checked: ${String(err)}`;
          throw new ReplayIncompleteError(stream, seq, last, reason, { cause: err });
        }
        if (replayDrained(info, delivered)) return state;
        const lost = info.delivered.consumer_seq - delivered;
        throw new ReplayIncompleteError(stream, seq, last, `${waited}, with ${info.num_pending} events still to deliver and ${lost} that did not arrive`);
      }
      const m = next.value;
      // The consumer numbers what it delivers, and delivers nothing twice (it expects no acks). An
      // event that got lost on the way, as when the connection broke, never comes.
      const { deliverySequence, pending } = m.info;
      if (deliverySequence !== delivered + 1) {
        throw new ReplayIncompleteError(stream, seq, last, `${deliverySequence - delivered - 1} delivered events did not arrive`);
      }
      state = await fold(jc.decode(m.data), state);
      seq = m.seq;
      delivered = deliverySequence;
      // The end of the log: the last sequence known at the start, or nothing left behind this
      // message. pending does not count deleted messages, so a deleted tail ends the replay here
      // instead of waiting for a sequence that will never be delivered.
      if (seq >= last || pending === 0) return state;
    }
  } finally {
    iter.stop();
  }
}

// replayDrained reports whether the replay consumer has nothing left to deliver and has delivered
// nothing beyond the message with delivery sequence `delivered`, the last one folded (0 before
// the first). The second condition keeps a message that reached the client after the watchdog
// stopped reading, and so was never folded, from passing the replay off as complete.
function replayDrained(info: ConsumerInfo, delivered: number): boolean {
  return info.num_pending === 0 && info.delivered.consumer_seq === delivered;
}
