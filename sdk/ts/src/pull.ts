// Reading a stream through a pull consumer, for the replay of an event log and for the durable mailbox.
// Mirrors the Go SDK's pull.go and _Puller of the Python SDK. nats.js is not used for it, because it
// limits a request in messages or in bytes but not in both, and because consume() splits its limit in
// bytes between several requests: an event that fits into none of them is never delivered.

import type { DeliveryInfo, Msg, NatsConnection, Subscription } from "nats";
import { identified, ownerOf } from "./identity";
import { newSecret, request } from "./request";
import { stateAPI } from "./subjects";

// What the server says in the status of a message when a request ends without one of the stream.
const statusNoMessages = 404;
const statusTimeout = 408; // expired, or other requests of the consumer wait for what there is

// The limit of a batch in bytes. A server disconnects a client to which it has more to send than its
// max_pending, 64 MB by default, and what was on the way is then lost: an event of a replay for good,
// a cast until its AckWait is over.
export const pullMaxBytes = 8 * 1024 * 1024;

// The limit of the messages asked for at once when each is asked for on its own. How large they are is not
// known beforehand, so each counts for the largest there can be. Identities exist only on the embedded
// server, whose max_pending is the default.
const pullSinglyMaxBytes = 32 * 1024 * 1024;

// How long a fetch that has a message already waits for more of them. A consumer at its limit of
// unacknowledged messages keeps a request to itself until it expires.
const pullMoreWaitMs = 100;

// Room for what the server counts into a message's size besides its headers and data: the subject and
// the ack subject.
const pullOverhead = 8 * 1024;

// How long an acknowledgement waits for the server to confirm it.
const ackTimeoutMs = 5_000;

// StreamMessage is a message that a consumer has delivered.
export class StreamMessage {
  readonly info: Pick<DeliveryInfo, "deliveryCount" | "streamSequence" | "deliverySequence" | "pending">;
  private acknowledged = false;

  constructor(
    private readonly nc: NatsConnection,
    private readonly msg: Msg,
    private readonly ackSubject: string,
  ) {
    this.info = parseAckSubject(ackSubject);
  }

  get subject(): string {
    return this.msg.subject;
  }

  get data(): Uint8Array {
    return this.msg.data;
  }

  get seq(): number {
    return this.info.streamSequence;
  }

  // ack acknowledges the message, unless it has been acknowledged already.
  ack(): void {
    if (this.acknowledged) return;
    this.nc.publish(this.ackSubject, "+ACK");
    this.acknowledged = true;
  }

  // ackSync is ack that waits until the server confirms it.
  async ackSync(): Promise<void> {
    if (this.acknowledged) return;
    this.acknowledged = true;
    await request(this.nc, this.ackSubject, new TextEncoder().encode("+ACK"), ackTimeoutMs);
  }

  // term tells the server never to deliver the message again, although it was not handled.
  term(): void {
    this.nc.publish(this.ackSubject, "+TERM");
  }

  // working tells the server that the message is still being handled, which restarts its AckWait.
  working(): void {
    this.nc.publish(this.ackSubject, "+WPI");
  }
}

// parseAckSubject reads what the server tells of a delivery in the subject for its acknowledgement:
//   $JS.ACK.<stream>.<consumer>.<deliveries>.<stream seq>.<consumer seq>.<time>.<pending>
// or, from newer servers, the same with <domain>.<account hash> behind $JS.ACK and more at the end.
export function parseAckSubject(subject: string): StreamMessage["info"] {
  const tokens = subject.split(".");
  const first = tokens.length > 9 ? 6 : 4;
  return {
    deliveryCount: Number(tokens[first]),
    streamSequence: Number(tokens[first + 1]),
    deliverySequence: Number(tokens[first + 2]),
    pending: Number(tokens[first + 4]),
  };
}

// Inbox collects what arrives under a subject prefix that nobody else can guess. Any thrall may publish into
// any inbox, and the name nats.js gives one can be computed from another.
export class Inbox {
  readonly prefix: string; // of the subjects it listens on, with the dot
  private readonly sub: Subscription;
  private arrived: Msg[] = []; // and not read yet, in order
  private failure: Error | undefined; // why nothing can come
  private closed = false;
  private wake: (() => void) | undefined; // ends the wait of next

  constructor(private readonly nc: NatsConnection) {
    const own = ownerOf(nc);
    this.prefix = `${own ? identified.inbox(own.name) : "_INBOX"}.${newSecret()}.`;
    this.sub = nc.subscribe(`${this.prefix}*`, {
      callback: (err, msg) => {
        if (err) this.failure = err;
        else this.arrived.push(msg);
        this.wake?.();
      },
    });
  }

  // shift returns the oldest message that is here already.
  shift(): Msg | undefined {
    return this.arrived.shift();
  }

  // next resolves with the next message, or with undefined when none comes before the deadline or the
  // inbox is closed.
  async next(deadline: number): Promise<Msg | undefined> {
    while (this.arrived.length === 0) {
      if (this.failure) throw this.failure;
      const left = deadline - performance.now();
      if (this.closed || left <= 0) return undefined;
      await new Promise<void>((resolve) => {
        const timer = setTimeout(resolve, left);
        this.wake = () => {
          clearTimeout(timer);
          resolve();
        };
      });
      this.wake = undefined;
    }
    return this.arrived.shift();
  }

  // close ends the subscription, and the wait for a message with it.
  close(): void {
    if (this.closed) return;
    this.closed = true;
    if (!this.nc.isClosed()) this.sub.unsubscribe();
    this.wake?.();
  }
}

function refusedToDeliver(m: Msg): Error {
  return new Error(`the server refused to deliver: ${m.headers?.code} ${m.headers?.description ?? ""}`.trimEnd());
}

// Puller fetches the messages of one consumer. It is for one reader: a fetch must end before the next
// begins.
export class Puller {
  private readonly across: boolean; // the stream is in another account; see fetchSingly
  private readonly next: string; // where the consumer takes requests for messages
  private readonly inbox: Inbox;
  private requests = 0; // made so far; numbers the subject of each one's answers

  constructor(
    private readonly nc: NatsConnection,
    stream: string,
    consumer: string,
  ) {
    this.across = ownerOf(nc) !== undefined;
    this.next = `${this.across ? stateAPI : "$JS.API"}.CONSUMER.MSG.NEXT.${stream}.${consumer}`;
    this.inbox = new Inbox(nc);
  }

  // close ends the subscription, and a fetch in progress with it. The consumer stays; what it has handed
  // out and nobody acknowledged is delivered again.
  close(): void {
    this.inbox.close();
  }

  // fetch resolves with what the consumer has to deliver, at most batch messages. It waits up to
  // timeoutMs for the first one and resolves with none when none came or the puller was closed. It does
  // not wait for the batch to fill up, and large messages come in batches of fewer. It rejects when the
  // server refuses to deliver.
  async fetch(batch: number, timeoutMs: number): Promise<StreamMessage[]> {
    // The previous fetch may have given up while its messages were on the way.
    const msgs = this.take(batch);
    if (msgs.length > 0) return msgs;
    const deadline = performance.now() + timeoutMs;
    if (this.across) return this.fetchSingly(batch, timeoutMs, deadline);
    let request = this.request(batch, timeoutMs, true);
    let askedAgain = false;
    while (msgs.length < batch) {
      const m = this.inbox.shift() ?? (await this.inbox.next(deadline));
      if (!m) break;
      if (m.reply) {
        msgs.push(new StreamMessage(this.nc, m, m.reply));
        continue;
      }
      if (m.subject !== request.subject) continue; // the end of a request that an earlier fetch did not wait for
      if (msgs.length > 0) break; // that was all there is, or all that fits
      const status = m.headers?.code;
      if (status !== statusNoMessages && status !== statusTimeout) {
        throw refusedToDeliver(m);
      }
      const now = performance.now();
      if (now >= request.expires) break;
      if (askedAgain) continue; // asking over and over would not bring a message any sooner
      // Turned away before its time: there is nothing, or other requests wait for what there is. One
      // that waits is answered only once it has been filled, so it asks for a single message.
      askedAgain = true;
      batch = 1;
      request = this.request(batch, deadline - now, false);
    }
    return msgs;
  }

  // fetchSingly is fetch from a stream in another account: it asks for each message on its own. To the
  // server an empty message is the end of an answer on its way between accounts, and a stored message may
  // be empty. What comes after it in a batch would be lost until the consumer delivers it again, and each
  // such loss counts as a failed delivery.
  private async fetchSingly(batch: number, timeoutMs: number, deadline: number): Promise<StreamMessage[]> {
    const earlier = this.requests;
    const window = Math.max(1, Math.floor(pullSinglyMaxBytes / (this.nc.info?.max_payload ?? pullSinglyMaxBytes)));
    const msgs: StreamMessage[] = [];
    this.request(1, timeoutMs, false);
    let unanswered = 1;
    let more = true; // until a request comes back without a message
    while (unanswered > 0) {
      const m = this.inbox.shift() ?? (await this.inbox.next(deadline));
      if (!m) break;
      if (!m.reply) {
        if (Number(m.subject.slice(this.inbox.prefix.length)) <= earlier) continue; // an earlier fetch did not wait for it
        unanswered--;
        more = false;
        const status = m.headers?.code;
        if (msgs.length === 0 && status !== statusNoMessages && status !== statusTimeout) throw refusedToDeliver(m);
        continue;
      }
      unanswered--;
      const msg = new StreamMessage(this.nc, m, m.reply);
      msgs.push(msg);
      // Ask for more as the answers come, half a window at a time.
      if (!more || unanswered > window / 2) continue;
      // The requests on the way have a claim on what the last message says is pending behind it.
      for (const wanted = Math.min(window, batch - msgs.length, msg.info.pending); unanswered < wanted; unanswered++) {
        this.request(1, pullMoreWaitMs, true);
      }
    }
    return msgs;
  }

  // take returns the messages that are here already, at most batch of them. Only a message of the stream
  // says where it is to be acknowledged; the others are words of the server's about a request. Either may
  // have a status and no data.
  private take(batch: number): StreamMessage[] {
    const msgs: StreamMessage[] = [];
    while (msgs.length < batch) {
      const m = this.inbox.shift();
      if (!m) break;
      if (m.reply) msgs.push(new StreamMessage(this.nc, m, m.reply));
    }
    return msgs;
  }

  // request asks the consumer for messages. It returns the subject under which the server reports on the
  // request and the time when the request expires: a little before the timeout, so that the server does
  // not deliver to a fetch that has just given up.
  private request(batch: number, timeoutMs: number, noWait: boolean): { subject: string; expires: number } {
    const wait = timeoutMs * 0.9;
    const body = { batch, max_bytes: this.maxBytes(), expires: Math.floor(wait * 1_000_000), no_wait: noWait };
    const subject = `${this.inbox.prefix}${++this.requests}`;
    const expires = performance.now() + wait;
    this.nc.publish(this.next, JSON.stringify(body), { reply: subject });
    return { subject, expires };
  }

  // maxBytes is the limit of a batch in bytes. A single message always fits, or it would never come.
  private maxBytes(): number {
    return Math.max(pullMaxBytes, (this.nc.info?.max_payload ?? 0) + pullOverhead);
  }
}
