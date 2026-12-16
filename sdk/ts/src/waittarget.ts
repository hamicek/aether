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
  // notAfterMs (wall-clock ms) ends the wait earlier: the deadline of the message a handler is
  // handling.
  notAfterMs?: number;
  // onWaiting is awaited before each pause; what it throws ends the call.
  onWaiting?: (target: string, waitedMs: number) => void | Promise<void>;
}

// isNoResponders reports whether err is the NATS "no responders" error: nobody was subscribed to
// the subject, so nobody received the request.
export function isNoResponders(err: unknown): boolean {
  return (err as NatsError | undefined)?.code === ErrorCode.NoResponders;
}

// callWaitingForTarget runs attempt until it does not fail for want of a target, or until the wait
// is over. The wait ends waitMs from now, and the last attempt is made at that instant. From a
// handler it may end earlier, at the deadline of the message being handled (notAfterMs); no attempt
// is made at that instant, since the caller of the handler has given up by then, so the call gives
// up as soon as the next attempt would not start before it. The last error is rethrown unchanged,
// so the caller sees the same "no responders" error a call without the wait would have. The wait is
// measured on the monotonic clock, so a wall-clock step does not stretch or cut it.
export async function callWaitingForTarget<R>(target: string, wait: TargetWait, attempt: () => Promise<R>): Promise<R> {
  const start = performance.now();
  let until = start + wait.waitMs;
  let attemptAtEnd = true;
  if (wait.notAfterMs !== undefined) {
    const handlerUntil = start + (wait.notAfterMs - Date.now());
    if (handlerUntil < until) {
      until = handlerUntil;
      attemptAtEnd = false;
    }
  }
  let pause = WAIT_FIRST_PAUSE_MS;
  for (let final = false; ; ) {
    try {
      return await attempt();
    } catch (err) {
      if (!isNoResponders(err) || final) throw err;
      const left = until - performance.now();
      if (left <= 0) throw err;
      if (left <= pause) {
        if (!attemptAtEnd) throw err; // the next attempt would not start before the handler's caller gives up
        final = true; // the pause ends with the wait, and so does the attempt after it
      }
      await wait.onWaiting?.(target, performance.now() - start);
      await new Promise((resolve) => setTimeout(resolve, Math.min(pause, left)));
      pause = Math.min(2 * pause, WAIT_MAX_PAUSE_MS);
    }
  }
}
