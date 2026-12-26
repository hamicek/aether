// Thrall-side singleton fencing for the TS SDK, mirroring the Go SDK. A scope="singleton"
// thrall verifies, independently of the lord, that it still holds its distributed KV lock:
// the lord injects the lock's bucket/key and a fencing epoch (AETHER_SINGLETON_*), and the
// thrall periodically reads the key and checks the epoch still matches. A confirmed loss
// (epoch superseded or key gone) terminates it at once; an unverifiable lock (bus unreachable)
// terminates it once the lease elapses, bounding any two-instance overlap to the lock TTL.
//
// The lord's lease is watched by the same loop, only with a second read before a missing key or a
// failed read past the lease counts as a loss. A living lord renews an expired lease under the same
// epoch: when the whole machine stops for longer than the TTL, the key expires on wake-up before the
// lord renews it, and a read under way at the time runs into its timeout. A lock never comes back
// that way (its holder renews by CAS), so a singleton gives up on the first missing key.

import { type NatsConnection } from "nats";
import { jetstreamOf } from "./connection";
import { type Logger } from "./log";

// Lease/interval mirror internal/singleton.TTL (3s) and the Go SDK. The interval (a third of
// the lease) is the verification cadence; the lease is the grace after which an unverifiable
// lock is presumed lost.
export const FENCE_LEASE_MS = 3000;
export const FENCE_INTERVAL_MS = 1000;

// LORD_FENCE_OPTIONS is how a thrall watches its lord's lease; it mirrors internal/lordlease. The bound
// on a read makes up for the recheck: without it an orphan on a dead bus would wait out the client's
// timeout (5 s) twice.
export const LORD_FENCE_OPTIONS: FenceOptions = { recheck: true, readTimeoutMs: 2000 };

export interface FenceConfig {
  bucket: string;
  key: string;
  epoch: number;
}

// fenceConfigFromEnv reads the fencing token; null for a non-singleton thrall (no env).
export function fenceConfigFromEnv(): FenceConfig | null {
  return fenceConfigFrom("AETHER_SINGLETON_BUCKET", "AETHER_SINGLETON_KEY", "AETHER_SINGLETON_EPOCH");
}

// lordFenceConfigFromEnv reads the lord-liveness token (AETHER_LORD_*), injected into every
// thrall the lord spawns; null for a thrall started outside a lord.
export function lordFenceConfigFromEnv(): FenceConfig | null {
  return fenceConfigFrom("AETHER_LORD_BUCKET", "AETHER_LORD_KEY", "AETHER_LORD_EPOCH");
}

function fenceConfigFrom(bucketEnv: string, keyEnv: string, epochEnv: string): FenceConfig | null {
  const bucket = process.env[bucketEnv];
  const key = process.env[keyEnv];
  const epochRaw = process.env[epochEnv];
  if (!bucket || !key || !epochRaw) return null;
  const epoch = parseInt(epochRaw, 10);
  if (!Number.isFinite(epoch) || epoch <= 0) return null;
  return { bucket, key, epoch };
}

export interface FenceOptions {
  leaseMs?: number;
  intervalMs?: number;
  // recheck asks for a second read in a row before a missing key, or a failed read past the lease,
  // counts as a loss. A superseded epoch is final either way.
  recheck?: boolean;
  // readTimeoutMs bounds one read; without it the client's own timeout applies.
  readTimeoutMs?: number;
}

// startFencingIfSingleton starts the fencing loop when the thrall is a singleton (the lord
// injected AETHER_SINGLETON_*); a no-op otherwise. Shared by start and startFSM. On a lock
// loss it terminates the process (os.Exit parity with the Go/Python SDKs).
export async function startFencingIfSingleton(
  nc: NatsConnection,
  name: string,
  log: Logger,
): Promise<void> {
  const cfg = fenceConfigFromEnv();
  if (!cfg) return;
  await startFencing(nc, cfg, "singleton fencing", log, (reason) => {
    log.error("singleton fencing: self-terminating", { name, reason });
    process.exit(1);
  });
}

// startLordLivenessFencing starts the lord-liveness fencing loop for EVERY thrall the lord
// spawned (the lord injected AETHER_LORD_*); a no-op for a thrall started outside a lord. Unlike
// singleton fencing it is not conditional on scope: any thrall self-terminates when its lord is
// gone or was replaced, closing the "no thrall survives its lord" invariant for a lord crash.
export async function startLordLivenessFencing(
  nc: NatsConnection,
  name: string,
  log: Logger,
): Promise<void> {
  const cfg = lordFenceConfigFromEnv();
  if (!cfg) return;
  await startFencing(nc, cfg, "lord-liveness fencing", log, (reason) => {
    log.error("lord-liveness fencing: self-terminating", { name, reason });
    process.exit(1);
  }, LORD_FENCE_OPTIONS);
}

const decoder = new TextDecoder();

// startFencing runs the verification loop. It returns a stop handle; onLost is called at most
// once and is expected to terminate the process. The loop self-schedules (no overlapping
// verifies) so a slow read never piles up requests.
export async function startFencing(
  nc: NatsConnection,
  cfg: FenceConfig,
  label: string,
  log: Logger,
  onLost: (reason: string) => void,
  opts: FenceOptions = {},
): Promise<{ stop: () => void }> {
  const leaseMs = opts.leaseMs ?? FENCE_LEASE_MS;
  const intervalMs = opts.intervalMs ?? FENCE_INTERVAL_MS;
  const recheck = opts.recheck ?? false;
  const kv = await jetstreamOf(nc).views.kv(cfg.bucket);

  let lastConfirmed = Date.now();
  // What the reads since lastConfirmed said: any of them failed to confirm, and any found no key.
  let doubted = false;
  let missing = false;
  let stopped = false;
  let timer: ReturnType<typeof setTimeout> | undefined;

  const stop = () => {
    stopped = true;
    if (timer) clearTimeout(timer);
  };

  const fireLost = (reason: string) => {
    stop();
    onLost(reason);
  };

  const tick = async () => {
    try {
      const entry = await within(opts.readTimeoutMs, kv.get(cfg.key));
      if (entry === null) {
        if (missing || !recheck) {
          fireLost(`${label} lost (key gone)`);
          return;
        }
        log.warn(`${label}: key gone, checking once more`);
        doubted = missing = true;
        return;
      }
      const rec = JSON.parse(decoder.decode(entry.value)) as { epoch?: number };
      if (rec.epoch !== cfg.epoch) {
        fireLost(`${label} lost (epoch superseded)`);
        return;
      }
      lastConfirmed = Date.now();
      doubted = missing = false;
    } catch (err) {
      // Cannot reach the KV: fail safe only once the lease has fully elapsed.
      if (Date.now() - lastConfirmed > leaseMs && (doubted || !recheck)) {
        fireLost(`${label} unverifiable for over ${leaseMs}ms: ${String(err)}`);
        return;
      }
      log.warn(`${label}: verify failed, will retry`, { err: String(err) });
      doubted = true;
    }
  };

  const schedule = () => {
    timer = setTimeout(run, intervalMs);
    timer.unref?.();
  };
  const run = async () => {
    if (stopped) return;
    await tick();
    if (!stopped) schedule();
  };
  schedule();

  return { stop };
}

// within rejects when read takes longer than timeoutMs (undefined waits for as long as it takes). An
// abandoned read ends with the client's own timeout and its answer is dropped.
async function within<T>(timeoutMs: number | undefined, read: Promise<T>): Promise<T> {
  if (timeoutMs === undefined) return read;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const expired = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error(`no answer within ${timeoutMs}ms`)), timeoutMs);
    timer.unref?.();
  });
  try {
    return await Promise.race([read, expired]);
  } finally {
    clearTimeout(timer);
  }
}
