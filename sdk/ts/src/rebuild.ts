// Event-sourced rebuild for the TS SDK, mirroring the Go SDK: a thrall appends domain events to
// its retention event log and, in init, rebuilds state by replaying that log through a fold
// ("log is truth, state is a projection"). The event log is a separate retention stream
// (provisioned opt-in by the lord), independent of the WorkQueue durable mailbox. At-least-once
// + replay -> the fold must be idempotent.

import { type NatsConnection, type ConsumerInfo, type Msg, JSONCodec, AckPolicy, DeliverPolicy, nanos } from "nats";
import { jetstreamManagerOf, jetstreamOf, linksOf, NoStorageError } from "./connection";
import { checkReplay, ownerOf } from "./identity";
import { Inbox, Puller, pullMaxBytes, type StreamMessage } from "./pull";
import { stateAPI, subjects } from "./subjects";
import type { Ctx } from "./thrall";

const jc = JSONCodec();

// How long a replay waits for the next message before it asks the replay consumer whether
// anything is left. The consumer delivers a stored log back to back, so a gap this long means
// either the log has no more events (purged or cut short during the replay) or delivery stopped
// (connection stalled, events lost on the way).
const REPLAY_IDLE_TIMEOUT_MS = 5_000;

// How many events the replay asks for at once. The more, the fewer round trips.
const REPLAY_BATCH = 512;

// How long the server keeps the ephemeral replay consumer while no request of the replay waits for
// events, that is while a batch is being folded. A consumer deleted during the replay would fail it, so
// this leaves half a second for each event of a batch.
const REPLAY_INACTIVE_THRESHOLD_MS = 5 * 60_000;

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
  const { bus, storage } = linksOf(ctx.nats);
  checkReplay(bus);
  if (!storage) throw new NoStorageError();
  const stream = subjects.eventLogStream(ctx.app, ctx.name);
  if (ownerOf(bus)) return replayDirectly(storage, stream, initial, fold, idleTimeoutMs);

  const nc = storage;
  const last = await endOfLog(nc, stream);
  if (last === 0) return initial;
  const jsm = await jetstreamManagerOf(nc);

  // Ephemeral consumer over the whole log.
  const ci = await jsm.consumers.add(stream, {
    ack_policy: AckPolicy.None,
    deliver_policy: DeliverPolicy.All,
    inactive_threshold: nanos(REPLAY_INACTIVE_THRESHOLD_MS),
  });
  // The log emptied between the stream info and the consumer (purged or deleted meanwhile).
  if (replayDrained(ci, 0)) return initial;

  const events = new Puller(nc, stream, ci.name);
  void nc.closed().then(() => events.close());
  let state = initial;
  let seq = 0; // stream sequence of the last folded event
  let delivered = 0; // consumer (delivery) sequence of the last folded event
  try {
    for (;;) {
      let batch: StreamMessage[];
      try {
        batch = await events.fetch(REPLAY_BATCH, idleTimeoutMs);
      } catch (err) {
        throw new ReplayIncompleteError(stream, seq, last, `reading the log failed: ${String(err)}`, { cause: err });
      }
      if (batch.length === 0) {
        if (nc.isClosed()) throw new ReplayIncompleteError(stream, seq, last, "the connection is closed");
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
      for (const m of batch) {
        // The consumer numbers what it delivers, and delivers nothing twice (it expects no acks). An
        // event that got lost on the way, as when the connection broke, never comes.
        const { streamSequence, deliverySequence, pending } = m.info;
        if (deliverySequence !== delivered + 1) {
          throw new ReplayIncompleteError(stream, seq, last, `${deliverySequence - delivered - 1} delivered events did not arrive`);
        }
        state = await fold(jc.decode(m.data), state);
        seq = streamSequence;
        delivered = deliverySequence;
        // The end of the log: the last sequence known at the start, or nothing left behind this
        // message. pending does not count deleted messages, so a deleted tail ends the replay here
        // instead of waiting for a sequence that will never be delivered.
        if (seq >= last || pending === 0) return state;
      }
    }
  } finally {
    events.close();
  }
}

// replayDrained reports whether the replay consumer has nothing left to deliver and has delivered
// nothing beyond the message with delivery sequence `delivered`, the last one folded (0 before
// the first). The second condition keeps a message that reached the client after the watchdog
// stopped reading, and so was never folded, from passing the replay off as complete.
function replayDrained(info: ConsumerInfo, delivered: number): boolean {
  return info.num_pending === 0 && info.delivered.consumer_seq === delivered;
}

// endOfLog returns the sequence of the last event, or 0 when there is nothing to replay: an empty log, or
// one whose retention has purged every message.
async function endOfLog(nc: NatsConnection, stream: string): Promise<number> {
  try {
    const { state } = await (await jetstreamManagerOf(nc)).streams.info(stream);
    return state.messages === 0 ? 0 : state.last_seq;
  } catch (err) {
    throw new Error(`event log stream ${stream} (is event_log enabled?): ${String(err)}`);
  }
}

// What the server says in the status of an answer to a direct read that carries no event.
const statusNoMore = 204; // the end of a batch
const statusNoEvents = 404; // nothing at the asked sequence or after it

// replayDirectly is the replay of a thrall with an identity. It asks for the events from a sequence on: it
// may not create a consumer (see attachConsumer in durable.ts). Nothing is kept on the server, so it does
// not matter how long the thrall takes over an event. Mirrors the Go SDK's replay.go.
export async function replayDirectly<S>(
  nc: NatsConnection,
  stream: string,
  initial: S,
  fold: (event: unknown, state: S) => Promise<S> | S,
  idleTimeoutMs: number,
): Promise<S> {
  const last = await endOfLog(nc, stream);
  if (last === 0) return initial;

  const answers = new Inbox(nc);
  void nc.closed().then(() => answers.close());
  let state = initial;
  let seq = 0; // stream sequence of the last folded event
  const incomplete = (reason: string, cause?: unknown) => new ReplayIncompleteError(stream, seq, last, reason, { cause });
  // No more than one batch is on the way, so the requests are the limit of what waits in the inbox.
  const ask = () => {
    const request = { seq: seq + 1, batch: REPLAY_BATCH, max_bytes: pullMaxBytes };
    nc.publish(`${stateAPI}.DIRECT.GET.${stream}`, JSON.stringify(request), { reply: `${answers.prefix}replay` });
  };
  const nextAnswer = async (): Promise<Msg> => {
    let m: Msg | undefined;
    try {
      m = await answers.next(performance.now() + idleTimeoutMs);
    } catch (err) {
      throw incomplete(`reading the log failed: ${String(err)}`, err);
    }
    if (m) return m;
    throw incomplete(nc.isClosed() ? "the connection is closed" : `no message for ${idleTimeoutMs} ms`);
  };
  try {
    for (;;) {
      try {
        ask();
      } catch (err) {
        throw incomplete(`reading the log failed: ${String(err)}`, err);
      }
      let previous = 0; // the event before this one in the batch, 0 for the first
      for (;;) {
        const m = await nextAnswer();
        const status = statusOf(m);
        if (status === statusNoEvents) return state; // the rest was deleted meanwhile
        if (status !== undefined && status !== statusNoMore) {
          throw incomplete(`the server refused to read: ${status} ${m.headers?.description ?? ""}`.trimEnd());
        }
        // Each answer names the one before it, so an event lost on the way does not go unnoticed.
        const before = numberIn(m, "Nats-Last-Sequence");
        if (before !== previous) throw incomplete(`event ${before} did not arrive`);
        if (status === statusNoMore) {
          if (numberIn(m, "Nats-Num-Pending") === 0) return state;
          break;
        }
        state = await fold(jc.decode(m.data), state);
        seq = previous = numberIn(m, "Nats-Sequence");
        if (seq >= last) return state;
      }
    }
  } finally {
    answers.close();
  }
}

// statusOf returns the status of an answer without an event, undefined for an event.
function statusOf(m: Msg): number | undefined {
  return m.headers?.last("Nats-Sequence") ? undefined : (m.headers?.code ?? 0);
}

// numberIn reads a number the server put in a header; NaN, which equals nothing, when it is not there. The
// server adds its own headers after those the event was stored with, which may have the same names: an event
// copied from another stream does.
function numberIn(m: Msg, header: string): number {
  const value = m.headers?.last(header);
  return value ? Number(value) : NaN;
}
