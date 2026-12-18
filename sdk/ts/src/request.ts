// A request whose reply nobody but the thrall asked can fake. Mirrors internal/identity/request.go.

import { randomBytes } from "crypto";
import { ErrorCode, NatsError, type Msg, type NatsConnection } from "nats";
import { identified, ownerOf } from "./identity";

const NO_RESPONDERS = 503; // the status the server answers with when nobody is subscribed to the subject

// request sends a request over nc and waits for the reply, as nc.request does. Every thrall may publish
// into every inbox, since anybody may have called it, so what keeps a thrall from answering a question
// put to another one is that it cannot know where the answer is expected. nc.request does not give
// that: it tells the replies of a connection apart by tokens from a generator that is not made to be
// unpredictable. With an identity the name under which a reply is expected is therefore a secret of its
// own for each request.
export async function request(nc: NatsConnection, subject: string, data: Uint8Array, timeoutMs: number): Promise<Msg> {
  const own = ownerOf(nc);
  if (!own) return nc.request(subject, data, { timeout: timeoutMs });
  if (timeoutMs < 1) throw new NatsError("timeout must be greater than 0", ErrorCode.InvalidOption); // as nc.request
  const msg = await repliesOf(nc, own.name).ask(subject, data, timeoutMs);
  if (msg.data.length === 0 && msg.headers?.code === NO_RESPONDERS) throw new NatsError(ErrorCode.NoResponders, ErrorCode.NoResponders);
  return msg;
}

// newSecret returns 128 random bits as a subject token.
export const newSecret = () => randomBytes(16).toString("hex");

interface Waiting {
  resolve(reply: Msg): void;
  reject(err: Error): void;
}

// Replies hands the replies that arrive on one connection to the requests waiting for them. They share a
// subscription, because one for each request would make every call slower.
class Replies {
  private readonly inbox: string; // the subject prefix of all of them, with the dot
  private readonly waiting = new Map<string, Waiting>(); // by secret

  constructor(
    private readonly nc: NatsConnection,
    caller: string,
  ) {
    this.inbox = `${identified.inbox(caller)}.${newSecret()}.`;
    nc.subscribe(`${this.inbox}*`, {
      callback: (err, msg) => {
        if (!err) return this.receive(msg);
        connections.delete(nc); // the subscription is gone; the next request makes another
        this.rejectAll(err);
      },
    });
    void nc.closed().then(() => this.rejectAll(new NatsError(ErrorCode.ConnectionClosed, ErrorCode.ConnectionClosed)));
  }

  async ask(subject: string, data: Uint8Array, timeoutMs: number): Promise<Msg> {
    const secret = newSecret();
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      return await new Promise<Msg>((resolve, reject) => {
        this.waiting.set(secret, { resolve, reject });
        timer = setTimeout(() => reject(new NatsError(ErrorCode.Timeout, ErrorCode.Timeout)), timeoutMs);
        this.nc.publish(subject, data, { reply: this.inbox + secret });
      });
    } finally {
      clearTimeout(timer);
      this.waiting.delete(secret);
    }
  }

  // receive passes a reply on. Only the first one to a request counts; one that nobody waits for any
  // more is dropped.
  private receive(msg: Msg): void {
    this.waiting.get(msg.subject.slice(this.inbox.length))?.resolve(msg);
  }

  private rejectAll(err: Error): void {
    for (const { reject } of this.waiting.values()) reject(err);
  }
}

const connections = new WeakMap<NatsConnection, Replies>();

function repliesOf(nc: NatsConnection, caller: string): Replies {
  let replies = connections.get(nc);
  if (!replies) {
    replies = new Replies(nc, caller);
    connections.set(nc, replies);
  }
  return replies;
}
