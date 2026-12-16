// Waiting for the target of a call to come up (CallOpts.waitForTargetMs). A lord starts its thralls
// concurrently, so a thrall that calls another right after it starts may find nobody subscribed
// yet: the call rejects at once with "no responders". The wait turns that into a bounded retry. It
// is safe because it retries exactly that error, which means nobody received the message - so
// nothing ever runs twice. Mirrors the Go SDK's WithWaitForTarget.

import { ErrorCode, type NatsError } from "nats";

// The pause between two attempts starts short, so a target that is a moment from subscribing is
// reached quickly, and doubles up to a ceiling, so a target that takes longer is not hammered.
export const WAIT_FIRST_PAUSE_MS = 100;
export const WAIT_MAX_PAUSE_MS = 1000;

export interface TargetWait {
  // waitMs is how long to keep trying, from the first attempt.
  waitMs: number;
  // notAfterMs ends the wait earlier: the deadline of the message a handler is handling.
  notAfterMs?: number;
  onWaiting?: (target: string, waitedMs: number) => void;
}

// isNoResponders reports whether err is the NATS "no responders" error: nobody was subscribed to
// the subject, so nobody received the request.
export function isNoResponders(err: unknown): boolean {
  return (err as NatsError | undefined)?.code === ErrorCode.NoResponders;
}

// callWaitingForTarget runs attempt until it does not fail for want of a target, or until the wait
// is over. No attempt starts after that; the last error is rethrown unchanged, so the caller sees
// the same "no responders" error a call without the wait would have.
export async function callWaitingForTarget<R>(target: string, wait: TargetWait, attempt: () => Promise<R>): Promise<R> {
  const start = Date.now();
  let until = start + wait.waitMs;
  if (wait.notAfterMs !== undefined && wait.notAfterMs < until) until = wait.notAfterMs;
  let pause = WAIT_FIRST_PAUSE_MS;
  for (;;) {
    try {
      return await attempt();
    } catch (err) {
      if (!isNoResponders(err)) throw err;
      const left = until - Date.now();
      if (left <= 0) throw err;
      wait.onWaiting?.(target, Date.now() - start);
      await new Promise((resolve) => setTimeout(resolve, Math.min(pause, left)));
      if (Date.now() >= until) throw err;
      pause = Math.min(2 * pause, WAIT_MAX_PAUSE_MS);
    }
  }
}
