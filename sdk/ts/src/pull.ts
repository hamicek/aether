// How much a reader asks a pull consumer for at once. A server disconnects a client to which it has
// more to send than its max_pending, 64 MB by default, and what was on the way is then lost: an event
// of a replay for good, a cast until its AckWait is over.

import type { NatsConnection } from "nats";

// The bytes asked for at once. Far below max_pending, because other messages take from it as well.
const pullBytes = 8 * 1024 * 1024;

// What a fetch limited in messages may come to. Only messages of the largest size get there, so it can be
// closer to max_pending.
const worstCaseBytes = 32 * 1024 * 1024;

// How many messages the library asks for along with a limit in bytes.
const libraryBatch = 100;

// Room for what the server counts into a message's size besides its headers and data: the subject and
// the ack subject.
const messageOverhead = 8 * 1024;

// pullMaxBytes is the limit of a request in bytes. A single message always fits, or it would never come.
export function pullMaxBytes(nc: NatsConnection): number {
  return Math.max(pullBytes, largestMessage(nc));
}

// fetchLimit is the limit of a fetch of at most room messages. The library takes a limit in bytes or in
// messages, not both, and one in bytes brings up to 100 messages. With less room than that it is in
// messages, as many as the server can send when each is the largest it takes.
export function fetchLimit(nc: NatsConnection, room: number): { max_bytes: number } | { max_messages: number } {
  if (room >= libraryBatch) return { max_bytes: pullMaxBytes(nc) };
  return { max_messages: Math.max(1, Math.min(room, Math.floor(worstCaseBytes / largestMessage(nc)))) };
}

// largestMessage is the size of the largest message the server takes, as it counts it.
function largestMessage(nc: NatsConnection): number {
  return (nc.info?.max_payload ?? 0) + messageOverhead;
}
