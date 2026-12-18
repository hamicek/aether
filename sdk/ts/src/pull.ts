// How much a reader asks a pull consumer for at once. A server disconnects a client to which it has
// more to send than its max_pending, 64 MB by default, and what was on the way is then lost: an event
// of a replay for good, a cast until its AckWait is over.

import type { NatsConnection } from "nats";

// The bytes asked for at once. Far below max_pending, because other messages take from it as well.
const pullBytes = 8 * 1024 * 1024;

// Room for what the server counts into a message's size besides its headers and data: the subject and
// the ack subject.
const messageOverhead = 8 * 1024;

// pullMaxBytes is the limit of a request in bytes. A single message always fits, or it would never come.
export function pullMaxBytes(nc: NatsConnection): number {
  return Math.max(pullBytes, largestMessage(nc));
}

// largestMessage is the size of the largest message the server takes, as it counts it.
function largestMessage(nc: NatsConnection): number {
  return (nc.info?.max_payload ?? 0) + messageOverhead;
}
