import { test, expect } from "bun:test";
import type { NatsConnection } from "nats";
import { fetchLimit, pullMaxBytes } from "./pull";

const MiB = 1024 * 1024;
const maxPending = 64 * MiB; // the server's default

const serverTaking = (maxPayload: number) => ({ info: { max_payload: maxPayload } }) as NatsConnection;

test("a request in bytes always has room for the largest message the server takes", () => {
  expect(pullMaxBytes(serverTaking(MiB))).toBe(8 * MiB);
  for (const maxPayload of [8 * MiB, 20 * MiB]) {
    expect(pullMaxBytes(serverTaking(maxPayload))).toBeGreaterThan(maxPayload);
  }
});

test("a fetch asks in bytes when a whole batch has room, and for no more messages than that otherwise", () => {
  const server = serverTaking(MiB);
  expect(fetchLimit(server, 128)).toEqual({ max_bytes: 8 * MiB });
  expect(fetchLimit(server, 100)).toEqual({ max_bytes: 8 * MiB });
  expect(fetchLimit(server, 99)).toEqual({ max_messages: 31 });
  expect(fetchLimit(server, 20)).toEqual({ max_messages: 20 });
  expect(fetchLimit(server, 1)).toEqual({ max_messages: 1 });
});

test("a fetch in messages stays below the server's max_pending even when all are of the largest size", () => {
  for (const maxPayload of [64 * 1024, MiB, 8 * MiB, 40 * MiB]) {
    const limit = fetchLimit(serverTaking(maxPayload), 99);
    if (!("max_messages" in limit)) throw new Error("a limit in messages was expected");
    expect(limit.max_messages).toBeGreaterThanOrEqual(1);
    expect(limit.max_messages * maxPayload).toBeLessThan(maxPending);
  }
});
