// Event-sourced rebuild for the TS SDK, mirroring the Go SDK: a thrall appends domain events to
// its retention event log and, in init, rebuilds state by replaying that log through a fold
// ("log is truth, state is a projection"). The event log is a separate retention stream
// (provisioned opt-in by the lord), independent of the WorkQueue durable mailbox. At-least-once
// + replay -> the fold must be idempotent.

import { type NatsConnection, type JsMsg, JSONCodec, AckPolicy, DeliverPolicy } from "nats";
import { subjects } from "./subjects";
import type { Ctx } from "./thrall";

const jc = JSONCodec();

// How long a replay waits for the next message before it gives up. The replay consumer delivers
// a stored log back to back, so a gap this long means delivery stopped (connection stalled,
// consumer gone); without this watchdog consume() would wait for the missing end forever.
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
// (delivery stalled, the replay consumer vanished, reading failed). Returning the state folded
// so far would pass a partial projection off as the whole log, so rebuild fails instead; a
// thrall whose init fails is restarted by its supervisor and replays again. replayedSeq is the
// sequence of the last event folded (0 if none), lastSeq the end of the log when the replay
// started.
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
  const js = nc.jetstream();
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
// A replay that stops before the end of the log rejects with ReplayIncompleteError rather than
// resolving with partial state: no message for 5 s, the replay consumer deleted, or reading the
// log failing. An error thrown by fold propagates unchanged.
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
  const stream = subjects.eventLogStream(ctx.app, ctx.name);
  const jsm = await nc.jetstreamManager();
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
  if (ci.num_pending === 0) return initial;
  const js = nc.jetstream();
  const consumer = await js.consumers.get(stream, ci.name);

  // consume() delivers available messages as they arrive (no waiting for a batch count, unlike
  // fetch), so replay is fast for any size; it never ends on its own, so the replay stops at the
  // end of the log and a watchdog bounds every wait for the next message.
  // abort_on_missing_resource: this consumer is never restored, so losing it must end the replay
  // with an error instead of waiting for the consumer to come back.
  const iter = await consumer.consume({ max_messages: 256, abort_on_missing_resource: true });
  const messages = iter[Symbol.asyncIterator]();
  let state = initial;
  let seq = 0;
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
        const reason = idle ? `no message for ${idleTimeoutMs} ms` : "the replay consumer stopped delivering";
        throw new ReplayIncompleteError(stream, seq, last, reason);
      }
      const m = next.value;
      state = await fold(jc.decode(m.data), state);
      seq = m.seq;
      // The end of the log: the last sequence known at the start, or nothing left behind this
      // message. pending does not count deleted messages, so a deleted tail ends the replay here
      // instead of waiting for a sequence that will never be delivered.
      if (seq >= last || m.info.pending === 0) return state;
    }
  } finally {
    iter.stop();
  }
}
