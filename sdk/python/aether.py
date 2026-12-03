"""aether - the Python SDK for thralls (genservers) in the ether (NATS).

Mirrors the TS and Go SDKs: the same JSON envelope, the same subjects and the same
GenServer semantics. A non-durable thrall reads call/cast/info from a single wildcard
subscription; a durable thrall (AETHER_DURABLE=1) reads call/info over core, but cast
from a durable JetStream consumer with ack (survives a crash). State is protected by a
single asyncio lock = a serialized mailbox.
"""

from __future__ import annotations

import asyncio
import base64
import json
import os
import ssl
import sys
import time
import traceback
import weakref
from collections import deque
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from typing import Any, Callable, Optional

import nats
from nats.errors import MaxPayloadError
from nats.js.errors import KeyNotFoundError, NotFoundError


# --- structured logging (mirrors internal/obs and the TS SDK log.ts) ---
_LOG_LEVELS = {"debug": 10, "info": 20, "warn": 30, "warning": 30, "error": 40}


def _level_from_env() -> int:
    """Resolve AETHER_LOG_LEVEL; empty or unknown falls back to info, so a typo never
    silences the runtime."""
    return _LOG_LEVELS.get(os.environ.get("AETHER_LOG_LEVEL", "").strip().lower(), 20)


def _format_from_env() -> str:
    return "json" if os.environ.get("AETHER_LOG_FORMAT", "").strip().lower() == "json" else "text"


def _render(fmt: str, level: str, msg: str, fields: dict) -> str:
    ts = datetime.now(timezone.utc).isoformat()
    if fmt == "json":
        return json.dumps({"time": ts, "level": level, "msg": msg, **fields})
    pairs = " ".join(f"{k}={v if isinstance(v, str) else json.dumps(v)}" for k, v in fields.items())
    return f"{ts} {level} {msg}" + (f" {pairs}" if pairs else "")


class Logger:
    """A minimal structured logger with level filtering and JSON/text rendering. The level
    and format come from the AETHER_LOG_* env the lord injects; base fields (app, name) are
    merged into every record so lord and thrall logs stay tellable apart on a shared stream."""

    def __init__(self, base=None, level=None, fmt=None, write=None):
        self._base = dict(base or {})
        self._level = level if level is not None else _level_from_env()
        self._fmt = fmt or _format_from_env()
        self._write = write or (lambda line: print(line, file=sys.stderr))

    def _emit(self, level_name: str, at: int, msg: str, fields: dict) -> None:
        if at < self._level:
            return
        self._write(_render(self._fmt, level_name, msg, {**self._base, **fields}))

    def debug(self, msg: str, **fields) -> None:
        self._emit("DEBUG", 10, msg, fields)

    def info(self, msg: str, **fields) -> None:
        self._emit("INFO", 20, msg, fields)

    def warn(self, msg: str, **fields) -> None:
        self._emit("WARN", 30, msg, fields)

    def error(self, msg: str, **fields) -> None:
        self._emit("ERROR", 40, msg, fields)

    def with_(self, **fields) -> "Logger":
        return Logger({**self._base, **fields}, self._level, self._fmt, self._write)


def new_logger(**base) -> Logger:
    return Logger(base)


class _MailboxStats:
    """Thrall self-metrics reported on each heartbeat (mirrors the Go SDK mailboxStats):
    depth = messages currently held, last_ms = duration of the most recent handler,
    processed = cumulative count of handled messages, expired = cumulative count of calls dropped
    unexecuted because their deadline had passed, running = handlers executing right now.

    A message is accounted in three steps: begin when it is received, started when its turn comes
    and its handler is about to run, end when the handler has returned. A call dropped before its
    turn ends with drop instead, so it is neither a processed message nor a latency sample; a
    message whose turn never came because the thrall is stopping ends with abandon. So
    depth - running is what is still waiting."""

    def __init__(self):
        self.depth = 0
        self.running = 0
        self.processed = 0
        self.expired = 0
        self.panics = 0  # handler crashes contained by a web thrall
        self.last_ms = 0.0

    def begin(self) -> float:
        self.depth += 1
        return time.perf_counter()

    def started(self) -> None:
        """The message's turn has come: it stops waiting and its handler runs. Paired with end."""
        self.running += 1

    def end(self, start: float) -> None:
        self.last_ms = (time.perf_counter() - start) * 1000.0
        self.processed += 1
        self.running -= 1
        self.depth -= 1

    def abandon(self) -> None:
        """The message left without its turn coming (its task was cancelled while it waited)."""
        self.depth -= 1

    def panicked(self) -> None:
        """Count a handler crash the thrall contained (the message itself still ends with end)."""
        self.panics += 1

    def drop(self) -> None:
        self.expired += 1
        self.depth -= 1

    def snapshot(self) -> dict:
        """The heartbeat payload. expired_total and in_flight are omitted while zero (the Go
        omitempty tags), so an idle thrall that never dropped a call reports the shape it always did."""
        m = {
            "mailbox_depth": self.depth,
            "mailbox_latency_ms": self.last_ms,
            "processed_total": self.processed,
        }
        if self.expired > 0:
            m["expired_total"] = self.expired
        if self.running > 0:
            m["in_flight"] = self.running
        if self.panics > 0:
            m["panics_total"] = self.panics
        return m


def _heartbeat_interval() -> float:
    """Seconds between heartbeats, from AETHER_HEARTBEAT_INTERVAL_MS (mirrors internal/obs): the
    lord injects it and derives its reaper threshold from the same value. Empty/invalid -> default
    2.0s; too-small -> floored to 0.1s."""
    try:
        ms = int(os.environ.get("AETHER_HEARTBEAT_INTERVAL_MS", ""))
    except (TypeError, ValueError):
        ms = 0
    if ms <= 0:
        ms = 2000
    elif ms < 100:
        ms = 100
    return ms / 1000.0


def _describe_dict(call_ops, cast_ops, version, last_err=None, concurrency=1) -> dict:
    """Build a thrall's self-description (mirrors wire.ThrallDescribe). Empty fields are omitted to
    match the Go omitempty wire form. last_err is a mutable {"msg", "ms"} holder, or None.
    concurrency is declared only above 1: a serialized thrall says nothing."""
    d: dict = {}
    if call_ops:
        d["call_ops"] = call_ops
    if cast_ops:
        d["cast_ops"] = cast_ops
    if version:
        d["version"] = version
    if last_err and last_err.get("msg"):
        d["last_error"] = last_err["msg"]
        d["last_error_ms"] = last_err["ms"]
    if concurrency > 1:
        d["concurrency"] = concurrency
    return d


async def _publish_heartbeat(nc, name, stats, describe=None) -> None:
    """Publish one liveness beat carrying the thrall's metrics and, when a describe is supplied, its
    self-description. Shared by the periodic loop and the crash-path dying breath."""
    payload = stats.snapshot()
    if describe is not None:
        payload["describe"] = describe()
    hb = {"v": 1, "kind": "hb", "to": name, "payload": payload, "ts": int(time.time() * 1000)}
    await nc.publish(_sub_hb(name), _encode(hb))


# --- singleton fencing (mirrors the Go/TS SDKs) ---
# Lease/interval mirror internal/singleton.TTL (3s): the interval is the verification cadence,
# the lease the grace after which an unverifiable lock is presumed lost.
_FENCE_LEASE_MS = 3000
_FENCE_INTERVAL_MS = 1000


def _fence_config_from_env() -> Optional[dict]:
    """Read the singleton fencing token the lord injects (AETHER_SINGLETON_*); None otherwise."""
    return _fence_config_from("AETHER_SINGLETON_BUCKET", "AETHER_SINGLETON_KEY", "AETHER_SINGLETON_EPOCH")


def _lord_fence_config_from_env() -> Optional[dict]:
    """Read the lord-liveness token (AETHER_LORD_*), injected into every thrall the lord spawns;
    None for a thrall started outside a lord."""
    return _fence_config_from("AETHER_LORD_BUCKET", "AETHER_LORD_KEY", "AETHER_LORD_EPOCH")


def _fence_config_from(bucket_env: str, key_env: str, epoch_env: str) -> Optional[dict]:
    bucket = os.environ.get(bucket_env)
    key = os.environ.get(key_env)
    epoch_raw = os.environ.get(epoch_env)
    if not bucket or not key or not epoch_raw:
        return None
    try:
        epoch = int(epoch_raw)
    except ValueError:
        return None
    if epoch <= 0:
        return None
    return {"bucket": bucket, "key": key, "epoch": epoch}


async def _fencing(
    label: str,
    kv: Any,
    cfg: dict,
    log: Any,
    stop: asyncio.Event,
    on_lost: Callable[[str], None],
    lease_ms: int = _FENCE_LEASE_MS,
    interval_ms: int = _FENCE_INTERVAL_MS,
) -> None:
    """Run a self-fencing loop independent of the lord: on each tick verify the epoch in the KV.
    On a confirmed loss (epoch superseded or key gone) it calls on_lost at once; when the KV
    cannot be reached it calls on_lost once the lease elapses without a confirmation, bounding
    the window in which the fenced condition may already have failed. on_lost is expected to
    terminate the process. label prefixes the log lines."""
    interval = interval_ms / 1000.0
    lease = lease_ms / 1000.0
    last_confirmed = time.monotonic()
    while not stop.is_set():
        try:
            entry = await kv.get(cfg["key"])
            rec = json.loads(bytes(entry.value))
            if rec.get("epoch") != cfg["epoch"]:
                on_lost(f"{label} lost (epoch superseded)")
                return
            last_confirmed = time.monotonic()
        except KeyNotFoundError:
            on_lost(f"{label} lost (key gone)")
            return
        except Exception as ex:  # noqa: BLE001  - cannot reach the KV: fail safe after the lease
            if time.monotonic() - last_confirmed > lease:
                on_lost(f"{label} unverifiable for over {lease_ms}ms: {ex}")
                return
            log.warn(f"{label}: verify failed, within lease", err=str(ex))
        try:
            await asyncio.wait_for(stop.wait(), timeout=interval)
        except asyncio.TimeoutError:
            pass


async def _start_fencing_if_singleton(
    nc: Any, name: str, log: Any, stop: asyncio.Event
) -> Optional[asyncio.Task]:
    """Start the singleton fencing loop when the thrall is a singleton; None otherwise. Shared by
    start and start_fsm. Opens the lock bucket up front (a failure propagates, mirroring the Go
    SDK); on a lock loss it hard-exits the process (os._exit), matching the Go/TS SDKs."""
    cfg = _fence_config_from_env()
    if cfg is None:
        return None
    kv = await nc.jetstream().key_value(cfg["bucket"])
    return asyncio.create_task(_fencing("singleton fencing", kv, cfg, log, stop,
                                        _exit_on_lost("singleton fencing", name, log)))


async def _start_lord_liveness_fencing(
    nc: Any, name: str, log: Any, stop: asyncio.Event
) -> Optional[asyncio.Task]:
    """Start the lord-liveness fencing loop for EVERY thrall the lord spawned (AETHER_LORD_*);
    None for a thrall started outside a lord. Unlike singleton fencing it is not conditional on
    scope: any thrall self-terminates when its lord is gone or was replaced, closing the "no
    thrall survives its lord" invariant for a lord crash."""
    cfg = _lord_fence_config_from_env()
    if cfg is None:
        return None
    kv = await nc.jetstream().key_value(cfg["bucket"])
    return asyncio.create_task(_fencing("lord-liveness fencing", kv, cfg, log, stop,
                                        _exit_on_lost("lord-liveness fencing", name, log)))


def _exit_on_lost(label: str, name: str, log: Any) -> Callable[[str], None]:
    """Production on_lost: log the loss and hard-exit. Tests inject their own on_lost so the
    shared fencing loop stays verifiable without exiting."""
    def on_lost(reason: str) -> None:
        log.error(f"{label}: self-terminating", name=name, reason=reason)
        os._exit(1)

    return on_lost


def _connect_kwargs(
    name: str, ca: Optional[str] = None, nkey_seed: Optional[str] = None
) -> dict:
    """Build the kwargs for nats.connect: the thrall name plus, when the bus is
    secured, a TLS context (server verification) and the nkey seed path. Absent
    fields leave the connection unsecured, exactly as before."""
    kwargs: dict[str, Any] = {"name": name}
    if ca:
        kwargs["tls"] = ssl.create_default_context(cafile=ca)
    if nkey_seed:
        kwargs["nkeys_seed"] = nkey_seed
    return kwargs
from nats.js.api import AckPolicy, ConsumerConfig, ConsumerInfo, DeliverPolicy


# --- subjects (must match the Go and TS sides) ---
def _sub_data(app: str, name: str) -> str:
    return f"aether.{app}.{name}.*"


def _sub_call(app: str, name: str) -> str:
    return f"aether.{app}.{name}.call"


def _sub_cast(app: str, name: str) -> str:
    return f"aether.{app}.{name}.cast"


def _sub_info(app: str, name: str) -> str:
    return f"aether.{app}.{name}.info"


def _sub_ctl(name: str) -> str:
    return f"aether._lord.{name}.ctl"


def _sub_hb(name: str) -> str:
    return f"aether._lord.{name}.hb"


def _sub_lord_ctl() -> str:
    # The lord's inbound control channel (thrall -> lord), request/reply, for runtime
    # spawn/stop. Unlike _sub_ctl, which is lord -> thrall.
    return "aether._lord.ctl"


def _stream(app: str, name: str) -> str:
    return f"aether_{app}_{name}"


# The KV bucket in which durable thralls count the handler starts of a redelivered cast (keyed
# <app>.<name>.<stream sequence>), to give up a poison message. Mirrors internal/wire DeliveryBucket.
_DELIVERY_BUCKET = "aether_deliveries"


def _sub_evt(app: str, name: str) -> str:
    # Event-sourcing append subject (opt-in), captured by a retention stream so it can be
    # replayed in init - unlike the WorkQueue mailbox.
    return f"aether.{app}.{name}.evt"


def _stream_evt(app: str, name: str) -> str:
    return f"aether_{app}_{name}_evt"


# The JetStream header an append carries to deduplicate an event within the event-log stream's
# duplicate window. Mirrors internal/wire DedupHeader (Go nats.MsgId / TS msgID set the same one).
_DEDUP_HEADER = "Nats-Msg-Id"


def _encode(e: dict) -> bytes:
    return json.dumps(e).encode()


def _decode(data: bytes) -> dict:
    return json.loads(data)


def _cast_envelope(trace: str, target: str, op: str, payload: Any,
                   idempotency_key: str | None) -> dict:
    """The envelope shared by the plain and the confirmed cast."""
    e = {"v": 1, "id": _next_id(), "trace": trace, "kind": "cast", "to": target, "op": op,
         "payload": payload if payload is not None else {}, "ts": int(time.time() * 1000)}
    if idempotency_key:
        e["idem"] = idempotency_key
    return e


# --- error replies: types, refusals, the typed call error (mirrors internal/wire and the Go SDK) ---

# The error types the runtime puts into an error reply's error.type (mirrors the wire.Err*
# constants). An FSM additionally answers "no_transition" and "guard_rejected".
ERR_HANDLER = "handler_error"  # the handler raised a plain exception: this request failed
ERR_UNKNOWN_OP = "unknown_op"  # the thrall has no call handler for the op
ERR_ESCALATED = "escalated"  # the handler asked to be crashed; the thrall restarts after replying
ERR_REFUSED = "refused"  # the thrall declined the request by a domain rule; error.code says which
ERR_DEADLINE_EXCEEDED = "deadline_exceeded"  # the call was dropped unexecuted past its deadline
ERR_REPLY_TOO_LARGE = "reply_too_large"  # the handler ran, but its reply did not fit one bus message
ERR_OVERLOADED = "overloaded"  # the mailbox was full: the call was refused at once, nothing ran


class CallError(RuntimeError):
    """The error a call raises when the target answered with an error reply. It carries the reply's
    error as the target sent it, so a caller tells the outcomes apart instead of matching text:

    - type "refused": the thrall declined the request by a rule of its domain. code is the thrall's
      stable machine code for the rule and message the human sentence. A normal answer, not a fault.
    - type "handler_error" / "unknown_op" / "escalated": the request failed in the thrall.
    - type "deadline_exceeded": the thrall got to the call after its deadline and dropped it
      unexecuted (retryable is True).
    - type "overloaded": the thrall's mailbox was full, so the call was refused at once and never
      executed (retryable is True). See overloaded and is_overloaded.

    A thrall built with an SDK that predates refusals reports everything as "handler_error" with an
    empty code. A call that got no reply at all raises the NATS error (timeout, no responders), not
    a CallError. It subclasses RuntimeError and str() stays "<type>: <message>" - what a failed
    call has always raised - so existing `except RuntimeError` code keeps working. Mirrors the Go
    SDK's CallError."""

    def __init__(self, error: Optional[dict]) -> None:
        if error is None:
            # A reply with status "error" but no error object is malformed; it still has to
            # surface as an error, typed as a handler failure since nothing says otherwise.
            error = {"type": ERR_HANDLER, "message": "error reply without detail"}
        self.type: str = error.get("type") or ERR_HANDLER
        self.code: str = error.get("code") or ""
        self.message: str = error.get("message") or ""
        self.retryable: bool = bool(error.get("retryable", False))
        super().__init__(f"{self.type}: {self.message}")

    @property
    def refused(self) -> bool:
        """Whether the target declined the request (as opposed to failing at it)."""
        return self.type == ERR_REFUSED

    @property
    def overloaded(self) -> bool:
        """Whether the target refused the call because its mailbox was full. Nothing ran, so the
        call may be retried, preferably after a pause, or sent elsewhere."""
        return self.type == ERR_OVERLOADED


def is_overloaded(err: Any) -> bool:
    """Whether err is a call refused by a full mailbox. False for every other outcome, including a
    transport error."""
    return isinstance(err, CallError) and err.overloaded


def as_refusal(err: Any) -> Optional[CallError]:
    """Return the refusal behind err, or None when err is not one - a failure of the thrall, a
    transport error, or anything else."""
    return err if isinstance(err, CallError) and err.refused else None


def refusal_code(err: Any) -> str:
    """Return the code of the refusal behind err, or "" when err is not a refusal. It makes mapping
    refusals to outcomes a plain dict lookup on the code."""
    refusal = as_refusal(err)
    return refusal.code if refusal is not None else ""


# The code of a refusal made without one (mirrors thrall.UnspecifiedRefusal in the Go SDK).
UNSPECIFIED_REFUSAL = "refused"


class Refuse(Exception):
    """The typed "no" of a handler: the request is understood and the thrall is healthy, but a rule
    of its domain forbids what was asked (not enough funds, the day is already closed). A handler
    raises it. It is the third outcome beside a plain exception ("this request failed") and
    Escalate ("crash me"), and the only one of the three that is not a failure:

    - the caller gets an error reply of type "refused" carrying code and message, which its SDK
      surfaces as a typed error (in Python a CallError with refused True);
    - the thrall's state is left as it was, exactly as for a plain exception;
    - nothing is recorded as the thrall's last error, and the refusal counts as a handled message.

    code is a stable, machine-readable identifier that callers branch on, so it is part of the
    thrall's contract: name it for the rule ("insufficient_funds"), never reword it (an empty code
    becomes UNSPECIFIED_REFUSAL). message is for people and may change freely.

    A refusal is never forwarded implicitly: a handler that calls another thrall and lets that
    call's CallError propagate gets a plain handler failure even when the other thrall refused,
    because a code from someone else's contract must not pose as this thrall's answer. To pass a
    downstream refusal on, say so: `r = as_refusal(err); if r: raise Refuse(r.code, r.message)`.
    """

    def __init__(self, code: str, message: str) -> None:
        # A refusal always carries a code - that is what tells a caller "the thrall said no" from
        # "the call failed" (refusal_code returns "" only for the latter) - so an empty one is replaced.
        code = code or UNSPECIFIED_REFUSAL
        super().__init__(f"refused ({code}): {message}")
        self.code = code
        self.message = message


def _refused_reply(req: dict, refusal: Refuse) -> dict:
    """The error reply that carries a refusal to the caller."""
    return {
        "v": 1,
        "id": req.get("id"),
        "kind": "reply",
        "status": "error",
        "error": {"type": ERR_REFUSED, "code": refusal.code, "message": refusal.message, "retryable": False},
    }


# --- call deadlines (mirrors internal/wire DeadlineAfter / Envelope.Expired and the Go SDK gate) ---
#
# A caller stamps a call with the instant it stops waiting; a thrall that only gets to the call
# after that instant drops it instead of executing a request nobody is waiting for - otherwise the
# caller's retry would run the write a second time.
#
# The deadline is stamped by the caller's clock and judged by the callee's, so the callee allows a
# skew tolerance. On one host the two are the same clock; across nodes kept by NTP they differ by
# tens of milliseconds, which the default covers with a wide margin. A callee whose clock runs
# ahead by more than the tolerance refuses live calls at once (loud, nothing executed, retryable);
# one that runs behind executes an expired call, which is the behavior without a deadline.
#
# A deadline narrows the window, it does not close it: a handler that starts just before the
# deadline can still finish after it. A caller that must not double-write sends an idempotency key
# as well.

DEFAULT_DEADLINE_SKEW_MS = 250


def _deadline_skew_ms() -> int:
    """This thrall's skew tolerance: AETHER_DEADLINE_SKEW_MS when it is a non-negative integer
    (0 = judge the deadline exactly), else the default. A thrall inherits the lord's environment,
    so setting it on the lord applies to every thrall it spawns."""
    raw = os.environ.get("AETHER_DEADLINE_SKEW_MS", "").strip()
    return int(raw) if raw.isdigit() else DEFAULT_DEADLINE_SKEW_MS


def _deadline_after(now_ms: int, timeout: float) -> Optional[int]:
    """The deadline a caller stamps on a call it will wait `timeout` seconds for, starting at
    now_ms. A non-positive timeout yields None (no deadline), never an already expired one."""
    return now_ms + int(round(timeout * 1000)) if timeout > 0 else None


def _overdue_ms(e: dict, now_ms: int, skew_ms: int) -> Optional[int]:
    """How far past its deadline the envelope is at now_ms, when that is more than the skew
    tolerance; None when it has not expired. An envelope without a deadline never expires."""
    deadline = e.get("deadline") or 0
    if deadline <= 0:
        return None
    overdue = now_ms - deadline
    return overdue if overdue > skew_ms else None


def _expired_reply(req: dict, overdue_ms: int) -> dict:
    """The reply to a call dropped past its deadline. The caller is normally gone, but one whose
    clock disagrees with ours is still waiting and should learn at once that nothing ran - hence
    retryable."""
    return {
        "v": 1,
        "id": req.get("id"),
        "kind": "reply",
        "status": "error",
        "error": {"type": ERR_DEADLINE_EXCEEDED,
                  "message": f"call expired {overdue_ms} ms before it could be handled", "retryable": True},
    }


# --- mailbox limits (mirrors internal/wire DefaultMailboxMax / DefaultMailboxMaxBytes / DefaultMaxDeliver) ---
#
# A thrall's mailbox holds every message it has received and not yet finished, bounded by a message
# count and a byte total (the count alone would let messages near max_payload hold gigabytes). A
# message is admitted while the mailbox holds fewer than the count and admitting it keeps the total
# within the bytes; an empty mailbox admits any message, so a large one cannot get stuck. A call that
# is not admitted is answered with ERR_OVERLOADED, a cast is dropped and counted.

DEFAULT_MAILBOX_MAX = 10_000
DEFAULT_MAILBOX_MAX_BYTES = 64 * 1024 * 1024
# How many times a durable thrall starts its handler on one cast before it gives the message up as
# poison (terminated, logged and counted).
DEFAULT_MAX_DELIVER = 5

# The environment variables that override the limits above (mirrors the wire.Env* names). The lord
# injects only the values its manifest sets; a thrall otherwise inherits them from the lord's
# environment. A value that is not a positive integer is ignored.
_ENV_MAILBOX_MAX = "AETHER_MAILBOX_MAX"
_ENV_MAILBOX_MAX_BYTES = "AETHER_MAILBOX_MAX_BYTES"
_ENV_MAX_DELIVER = "AETHER_MAX_DELIVER"


def _overloaded_reply(req: dict, mailbox_max: int, mailbox_max_bytes: int) -> dict:
    """The reply to a call refused because the mailbox was full: retryable, since the call was never
    queued or executed. The text is part of the wire contract's golden fixtures, so every SDK words
    it the same way."""
    return {
        "v": 1,
        "id": req.get("id"),
        "kind": "reply",
        "status": "error",
        "error": {"type": ERR_OVERLOADED,
                  "message": f"mailbox full (at most {mailbox_max} messages or {mailbox_max_bytes} bytes), "
                             "call refused before it could be handled",
                  "retryable": True},
    }


class _DeadlineGate:
    """Stands in front of a thrall's call handlers and turns away calls whose caller has already
    stopped waiting. It is consulted once the mailbox lock is held, i.e. at the last moment before
    the handler would run."""

    def __init__(self, stats: _MailboxStats, log: Any) -> None:
        self._skew_ms = _deadline_skew_ms()
        self._stats = stats
        self._log = log

    def drop(self, e: dict) -> Optional[dict]:
        """Return None for a live call. For an expired one, account it as dropped (not as
        processed), log it, and return the "deadline_exceeded" reply to send to the caller."""
        overdue = _overdue_ms(e, int(time.time() * 1000), self._skew_ms)
        if overdue is None:
            return None
        return self.expire(e, overdue)

    def expire(self, e: dict, overdue: int) -> dict:
        """Turn away a call whose deadline passed overdue ms ago: account it as dropped, log it,
        and return the "deadline_exceeded" reply to send to the caller."""
        self._stats.drop()
        self._log.warn("dropping expired call - its caller stopped waiting", op=e.get("op"),
                       trace=e.get("trace"), overdue_ms=overdue)
        return _expired_reply(e, overdue)

    def expires_in_ms(self, e: dict) -> Optional[int]:
        """How long from now this gate would start dropping the call (its deadline plus the skew
        tolerance), or None for a call that needs no timer: one without a deadline, which never
        expires, or one whose deadline is more than _MAX_QUEUED_WAIT_MS away."""
        deadline = e.get("deadline")
        if not isinstance(deadline, (int, float)) or deadline <= 0:
            return None
        remaining = int(deadline) - int(time.time() * 1000)
        if remaining > _MAX_QUEUED_WAIT_MS:
            return None
        return remaining + self._skew_ms


# The longest a waiting call is given a timer for (24 hours). A deadline further away is not worth
# timing; such a call waits like one without a deadline, and the gate still judges it when its turn
# comes. The same bound as the Go and TS SDKs, where a longer timer would misfire.
_MAX_QUEUED_WAIT_MS = 24 * 60 * 60 * 1000


class _CallPool:
    """What a concurrent web thrall has in place of the serialized mailbox for its calls: it runs
    up to limit handlers at once and makes the rest wait their turn. "At once" means interleaved
    at their awaits on the one event loop - a handler that never awaits still runs alone.

    Waiting is bounded by the caller, not by a queue length. A call that finds every slot taken
    waits for one; if its deadline passes first it is dropped right then - unexecuted, accounted
    and answered exactly as the deadline gate drops a call - so calls nobody waits for any more do
    not pile up behind slow handlers. A call without a deadline waits as long as it takes. Slots
    are handed out in arrival order, but a concurrent thrall makes no ordering promise."""

    def __init__(self, limit: int, gate: _DeadlineGate, stats: _MailboxStats, log: Any) -> None:
        self._limit = limit
        self._gate = gate
        self._stats = stats
        self._log = log
        self._active = 0
        self._waiting: deque = deque()  # futures of calls waiting for a slot, oldest first
        self._pending: set = set()  # the task of every call submitted and not yet finished

    def submit(self, e: dict, respond: Callable[[dict], Any], handle: Callable[[], Any]) -> None:
        """Take one received call and return at once. handle runs on the call's own task when a
        slot is free and the call's caller is still waiting; otherwise the call is dropped and
        respond is awaited with the deadline_exceeded reply."""
        task = asyncio.ensure_future(self._serve(e, respond, handle, self._stats.begin()))
        self._pending.add(task)
        task.add_done_callback(lambda done: self._finished(done, e))

    def _finished(self, task, e: dict) -> None:
        """A call's task ended. handle answers its own failures, so an exception that escapes it
        happened while answering (the bus went away mid-reply); it is logged rather than left to
        the event loop's "exception was never retrieved"."""
        self._pending.discard(task)
        if not task.cancelled() and task.exception() is not None:
            self._log.error("serving a call failed outside its handler", op=e.get("op"),
                            trace=e.get("trace"), err=repr(task.exception()))

    async def _serve(self, e: dict, respond, handle, received: float) -> None:
        try:
            taken = await self._acquire(e)
        except asyncio.CancelledError:
            self._stats.abandon()
            raise
        if not taken:
            overdue = int(time.time() * 1000) - int(e.get("deadline") or 0)
            await respond(self._gate.expire(e, overdue))
            return
        try:
            # The slot may have come free at the very moment the deadline passed; the gate decides,
            # as it does for the mailbox, at the last moment before the handler would run.
            expired = self._gate.drop(e)
            if expired is not None:
                await respond(expired)
                return
            self._stats.started()
            try:
                await handle()
            finally:
                self._stats.end(received)
        finally:
            self._release()

    async def _acquire(self, e: dict) -> bool:
        """Wait for a free slot. False means the call's deadline (plus the skew tolerance) passed
        first, and no slot was taken."""
        if self._active < self._limit:
            self._active += 1
            return True
        loop = asyncio.get_running_loop()
        waiter = loop.create_future()
        self._waiting.append(waiter)
        wait_ms = self._gate.expires_in_ms(e)
        timer = None
        if wait_ms is not None:
            # One past the tolerance, so a call dropped here is expired by the gate's own rule.
            timer = loop.call_later((max(0, wait_ms) + 1) / 1000.0, self._give_up, waiter)
        try:
            return await waiter
        except asyncio.CancelledError:
            # Cancelled between being handed the slot and resuming: give the slot back.
            if waiter.done() and not waiter.cancelled() and waiter.result():
                self._release()
            raise
        finally:
            if timer is not None:
                timer.cancel()

    def _give_up(self, waiter) -> None:
        """The waiter's deadline passed: take it out of the queue and tell it no slot is coming."""
        if not waiter.done():
            self._waiting.remove(waiter)
            waiter.set_result(False)

    def _release(self) -> None:
        """Hand the slot to the longest-waiting call that still wants it, or free it."""
        while self._waiting:
            waiter = self._waiting.popleft()
            if not waiter.done():  # a cancelled waiter (the thrall is stopping) is skipped
                waiter.set_result(True)
                return
        self._active -= 1

    async def drain(self) -> None:
        """Return once every submitted call has finished or been dropped. It does not turn calls
        away: the thrall stops reading before it drains, and a call that was already taken is
        served like any other."""
        while self._pending:
            await asyncio.gather(*list(self._pending), return_exceptions=True)


# --- confirmed cast (mirrors sdk/go/thrall/confirm.go and the TS castConfirmed) ---
#
# A plain cast is a core publish: the sender learns nothing about whether the durable mailbox
# stored it, so a message sent while the bus is unreachable is lost without the sender knowing.
# A confirmed cast publishes through JetStream and returns only after the target's mailbox
# stream acknowledged the write.

class NotDurableError(Exception):
    """A confirmed cast whose target has no durable mailbox. Nothing is sent: a JetStream publish
    to such a target would reach its core subscription, be processed and never be acknowledged,
    so the sender would time out, retry and get it processed twice."""

    def __init__(self, target: str):
        super().__init__(f'confirmed cast to "{target}": target has no durable mailbox')
        self.target = target


# JetStream API error code for "stream not found" (nats-py raises the generic NotFoundError).
_STREAM_NOT_FOUND = 10059

# Mailboxes confirmed to exist, per connection (whether a stream exists is a property of the
# cluster a connection talks to). Only a positive answer is cached, so a target provisioned as
# durable later works immediately; a mailbox deleted after it was cached makes the publish fail,
# never succeed silently.
_known_mailboxes: weakref.WeakKeyDictionary[Any, set[str]] = weakref.WeakKeyDictionary()


async def _send_confirmed_cast(nc: Any, app: str, trace: str, target: str, op: str, payload: Any,
                               timeout: float, idempotency_key: str | None) -> None:
    deadline = time.monotonic() + timeout
    stream = _stream(app, target)
    await _ensure_mailbox(nc, stream, target, deadline)
    e = _cast_envelope(trace, target, op, payload, idempotency_key)
    headers = {_DEDUP_HEADER: idempotency_key} if idempotency_key else None
    # stream= makes the server reject the write unless the target's mailbox is the one storing it.
    await nc.jetstream().publish(_sub_cast(app, target), _encode(e), timeout=_remaining(deadline),
                                 stream=stream, headers=headers)


async def _ensure_mailbox(nc: Any, stream: str, target: str, deadline: float) -> None:
    known = _known_mailboxes.setdefault(nc, set())
    if stream in known:
        return
    try:
        await nc.jetstream(timeout=_remaining(deadline)).stream_info(stream)
    except NotFoundError as err:
        if err.err_code == _STREAM_NOT_FOUND:
            raise NotDurableError(target) from err
        raise
    known.add(stream)


def _remaining(deadline: float) -> float:
    return max(0.001, deadline - time.monotonic())


_id_seq = 0


def _next_id() -> str:
    # A simple envelope id (wire-shape parity with Go/TS). nats-py pairs the reply via
    # its own inbox, so this id is informational, not the correlation key.
    global _id_seq
    _id_seq += 1
    return f"{int(time.time() * 1000):x}-{_id_seq:x}"


_trace_seq = 0


def _new_trace() -> str:
    """Mint a fresh correlation id for an edge (a message that starts a new operation)."""
    global _trace_seq
    _trace_seq += 1
    return f"t-{int(time.time() * 1000):x}-{_trace_seq:x}"


def _or_new_trace(trace: str) -> str:
    """Return the given trace, or a fresh one when it is empty."""
    return trace if trace else _new_trace()


# Durable consumer tuning (mirrors the Go/TS SDKs). Fetching a batch amortizes the per-message
# server round-trip a fetch(1) loop pays per cast; the batch is processed and acked in arrival
# order, so FIFO holds in the happy path. ack_wait bounds how long the last message in a batch
# may sit unacked while earlier ones process; max_ack_pending (>= batch) bounds in-flight unacked.
_DURABLE_BATCH = 128
_DURABLE_FETCH_TIMEOUT = 1  # seconds; keeps the stop check responsive
_DURABLE_ACK_WAIT = 30  # seconds
_DURABLE_MAX_ACK_PENDING = 512


async def _cast_pull_loop(nc, app: str, name: str, stop: asyncio.Event, on_cast: Callable[..., Any]) -> None:
    """Drain casts from a durable JetStream consumer with explicit ack, in batches.

    While the thrall is down, casts accumulate in the stream (the lord created it) and are
    drained on its return. At-least-once -> on_cast must be idempotent.
    """
    js = nc.jetstream()
    psub = await js.pull_subscribe(
        _sub_cast(app, name),
        durable=name,
        stream=_stream(app, name),
        config=ConsumerConfig(
            deliver_policy=DeliverPolicy.ALL,
            ack_wait=_DURABLE_ACK_WAIT,
            max_ack_pending=_DURABLE_MAX_ACK_PENDING,
        ),
    )
    while not stop.is_set():
        try:
            msgs = await psub.fetch(_DURABLE_BATCH, timeout=_DURABLE_FETCH_TIMEOUT)
        except Exception:  # noqa: BLE001  (timeout / no messages)
            continue
        for m in msgs:
            # On escalation on_cast acks (synchronously) before it crashes, so the poison cast is
            # not redelivered; the happy path returns here and we ack in arrival order.
            await on_cast(_decode(m.data), ack_durable=m.ack_sync)  # process ...
            await m.ack()  #                                          ... and only then ack (FIFO)


# Handler shapes hold the GenServer semantics:
#   handle_call: (payload, state, ctx) -> (reply, new_state)
#   handle_cast: (payload, state, ctx) -> new_state
CallHandler = Callable[[Any, Any, "Ctx"], Any]
CastHandler = Callable[[Any, Any, "Ctx"], Any]


class Escalate(Exception):
    """The typed "let it crash" signal. A handler that raises it asks the runtime to terminate
    the thrall with an abnormal exit, so the lord restarts it through init per the thrall's
    restart policy - real OTP semantics without a manual os._exit in application code. A plain
    exception keeps its old meaning: reply the caller an error (call) or log it (cast), and
    keep living.
    """

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


# _exit_process terminates the thrall process. It is a module attribute so dispatch tests can
# observe escalation without killing the test process; production exits for real. os._exit is
# used (not sys.exit) so the crash is immediate and cannot be swallowed by an except.
_exit_process: Callable[[int], None] = os._exit


# --- event log errors (mirror thrall.ErrDuplicate / thrall.ErrReplayIncomplete in the Go SDK) ---

class DuplicateAppend(Exception):
    """Raised by Ctx.append(..., reject_duplicate=True) when the stream dropped the event as a
    duplicate: an event with the same dedup_key is already in the log within the stream's
    duplicate window. Nothing new was written, so state derived from the bytes just appended
    must not advance."""

    def __init__(self, dedup_key: str):
        super().__init__(f'append: event with dedup key "{dedup_key}" is already in the log')
        self.dedup_key = dedup_key


class ReplayIncomplete(RuntimeError):
    """Raised by rebuild when the replay stopped before reaching the end of the log (a fetch
    timed out while events were still left to deliver, the replay consumer is gone, reading
    failed). Partial state is never returned as if it were complete: raising from init crashes
    the thrall and the lord restarts it, which is right when the log is the truth. replayed is
    the stream sequence of the last event folded (0 if none), last the log's last sequence when
    the replay started, reason what stopped it."""

    def __init__(self, stream: str, replayed: int, last: int, reason: str):
        super().__init__(
            f"event log {stream}: replay incomplete, replayed up to seq {replayed} of {last}: {reason}"
        )
        self.stream = stream
        self.replayed = replayed
        self.last = last
        self.reason = reason


# defaultIdempotencyMax bounds the dedup cache when a thrall enables idempotence without a size.
_DEFAULT_IDEMPOTENCY_MAX = 1024


def _dedup_key(e: dict) -> str:
    """The idempotency key an idempotent thrall deduplicates on: the caller-supplied idem when set,
    else the per-send envelope id. Keying on id never conflates two distinct sends (each mints a
    fresh id) but still catches an exact redelivery of the same message."""
    return e.get("idem") or e.get("id") or ""


class _DedupCache:
    """Bounded, generational (FIFO) cache of processed idempotency keys and their cached call
    replies. Two generations bound memory at ~2*max with O(1) inserts and no LRU list: when the
    current generation fills it becomes the previous one and a fresh current starts; a lookup
    checks both. A cast stores None (presence in the dict means "already processed"). Not
    thread-safe - the caller (the serialized mailbox) holds its lock.
    """

    _MISS = object()

    def __init__(self, max_entries: int) -> None:
        self.max = max_entries if max_entries > 0 else _DEFAULT_IDEMPOTENCY_MAX
        self.current: dict[str, Any] = {}
        self.previous: dict[str, Any] = {}

    def get(self, key: str) -> tuple[Any, bool]:
        """Return (cached_reply, seen); cached_reply is None for a cast or a miss."""
        v = self.current.get(key, self._MISS)
        if v is self._MISS:
            v = self.previous.get(key, self._MISS)
        if v is self._MISS:
            return None, False
        return v, True

    def put(self, key: str, reply: Any) -> None:
        """Record a processed key with its cached reply (None for a cast), rotating generations
        when the current one is full."""
        if len(self.current) >= self.max:
            self.previous = self.current
            self.current = {}
        self.current[key] = reply


@dataclass
class SpawnSpec:
    # Request to spawn a child at runtime. Mirrors internal/wire.SpawnSpec: the subset of
    # a manifest thrall relevant to a dynamic child (always local scope, single instance).
    name: str
    cmd: str
    restart: str = ""  # permanent | transient | temporary (default permanent)
    durable: bool = False  # true -> casts go through JetStream
    event_log: bool = False  # true -> provision an event-sourcing log (append/rebuild)
    mailbox_max: int = 0  # mailbox limit in messages (0 = DEFAULT_MAILBOX_MAX)
    mailbox_max_bytes: int = 0  # mailbox limit in bytes (0 = DEFAULT_MAILBOX_MAX_BYTES)
    max_deliver: int = 0  # handler starts a durable cast gets before it is poison (0 = DEFAULT_MAX_DELIVER)

    def _payload(self) -> dict:
        # Omit empty optional fields for wire parity with the Go/TS json (omitempty).
        p: dict = {"name": self.name, "cmd": self.cmd}
        if self.restart:
            p["restart"] = self.restart
        if self.durable:
            p["durable"] = self.durable
        if self.event_log:
            p["event_log"] = self.event_log
        if self.mailbox_max:
            p["mailbox_max"] = self.mailbox_max
        if self.mailbox_max_bytes:
            p["mailbox_max_bytes"] = self.mailbox_max_bytes
        if self.max_deliver:
            p["max_deliver"] = self.max_deliver
        return p


async def _lord_control(nc: Any, op: str, payload: Any, timeout: float) -> Any:
    # Send a spawn/stop request on the lord's control channel; return the reply payload,
    # or raise RuntimeError with the lord's refusal.
    req = {"v": 1, "id": _next_id(), "kind": "ctl", "op": op, "payload": payload,
           "ts": int(time.time() * 1000)}
    msg = await nc.request(_sub_lord_ctl(), _encode(req), timeout=timeout)
    reply = _decode(msg.data)
    if reply.get("status") == "error":
        raise CallError(reply.get("error"))
    return reply.get("payload")


class Client:
    """Calls and casts to thralls over a NATS connection. It needs nothing else: no lord, no
    environment, no running thrall - so a gateway, a CLI, a test or a library can talk to the ether
    with the same envelope a thrall's own ctx.call produces. app is the app it addresses by
    default; trace, when given, is carried by every send that does not name its own. A Client is
    immutable. Mirrors the Go SDK's Client."""

    def __init__(self, nc: Any, app: str, trace: str = "") -> None:
        self._nc = nc
        self.app = app
        self._trace = trace

    def with_(self, app: str | None = None, trace: str | None = None) -> "Client":
        """Return a copy of the client with another default app and/or trace, leaving this one
        untouched - e.g. binding a per-request trace to a long-lived client: client.with_(trace=t)."""
        return Client(self._nc, app or self.app, trace or self._trace)

    async def call(self, target: str, op: str, payload: Any = None, timeout: float = 5.0,
                   idempotency_key: str | None = None, app: str | None = None,
                   trace: str | None = None) -> Any:
        """Synchronous request/reply (GenServer.call). Returns the reply payload; raises a
        CallError when the target answered with an error reply, or the NATS error when no reply
        arrived. app addresses a thrall in another app (aether.<app>.<target>.call).

        The envelope carries the instant this call stops waiting (now + timeout), so a thrall that
        only gets to it later drops it instead of executing a request nobody is waiting for.
        idempotency_key: on an idempotent thrall a retry carrying the same key returns the first
        reply. See AE-077."""
        now_ms = int(time.time() * 1000)
        req = {"v": 1, "id": _next_id(), "trace": _or_new_trace(trace or self._trace), "kind": "call",
               "to": target, "op": op, "payload": payload if payload is not None else {}, "ts": now_ms}
        if idempotency_key:
            req["idem"] = idempotency_key
        deadline = _deadline_after(now_ms, timeout)
        if deadline is not None:
            req["deadline"] = deadline
        msg = await self._nc.request(_sub_call(app or self.app, target), _encode(req), timeout=timeout)
        reply = _decode(msg.data)
        if reply.get("status") == "error":
            raise CallError(reply.get("error"))
        return reply.get("payload")

    async def cast(self, target: str, op: str, payload: Any = None,
                   idempotency_key: str | None = None, app: str | None = None,
                   trace: str | None = None) -> None:
        """Fire-and-forget (GenServer.cast): it says nothing about whether the target received or
        handled the message. idempotency_key: on an idempotent thrall a duplicate cast with the
        same key is skipped. See AE-077."""
        e = _cast_envelope(_or_new_trace(trace or self._trace), target, op, payload, idempotency_key)
        await self._nc.publish(_sub_cast(app or self.app, target), _encode(e))

    async def cast_confirmed(self, target: str, op: str, payload: Any = None, timeout: float = 5.0,
                             idempotency_key: str | None = None, app: str | None = None,
                             trace: str | None = None) -> None:
        """A cast to a durable thrall that returns only once the message is durably stored in the
        target's mailbox. Returning means stored; an exception means the message may not be stored
        and the caller decides whether to retry (with the same idempotency_key, so a retry of a
        message that did land is deduplicated). A target without a durable mailbox raises
        NotDurableError. timeout bounds the whole send. Mirrors the Go SDK CastConfirmed."""
        await _send_confirmed_cast(self._nc, app or self.app, _or_new_trace(trace or self._trace),
                                   target, op, payload, timeout, idempotency_key)


@dataclass
class Ctx:
    # trace and msg_id describe the message being handled, so a Ctx is only valid for the handler
    # invocation it was passed to: do not keep it for later. A serialized thrall reuses one Ctx
    # for every message; a concurrent web thrall (def_web(serve=...)) hands each request its own.
    #
    # WE DO NOT HIDE NATS BEHIND THE THRALL - full access to JetStream, KV, its own subjects.
    nats: Any
    name: str
    app: str
    # Structured logger pre-tagged with app and name, configured from the logging env the
    # lord injected - handlers should log through it.
    log: Any = None
    # trace is the correlation id of the message currently being handled; ctx.call/ctx.cast
    # propagate it to downstream messages so one operation can be followed across processes.
    trace: str = ""
    # msg_id is the id of the message currently being handled (the envelope's id). Unlike trace
    # (which spans a whole operation), it is unique per message, so a handler can pass it as
    # append's dedup_key to make a redelivered command idempotent - see the command-key pattern.
    msg_id: str = ""
    # singleton_epoch is this thrall's fencing epoch when it is a singleton (0 otherwise), constant
    # for the process lifetime. Singleton fencing only bounds liveness overlap, not write access;
    # for strict single-writer against an external resource, send this epoch with every write and
    # have the resource reject a lower one - the write-side fencing token pattern (DESIGN §14).
    singleton_epoch: int = 0

    def _client(self) -> Client:
        """This thrall's view of the ether: its connection and app, carrying the trace of the
        message currently being handled. Built per send because the trace changes per message."""
        return Client(self.nats, self.app, self.trace)

    async def call(self, target: str, op: str, payload: Any = None, timeout: float = 5.0,
                   idempotency_key: str | None = None, app: str | None = None,
                   trace: str | None = None) -> Any:
        """Trace-propagating request/reply to another thrall (GenServer.call): the downstream
        message carries the trace of the message currently being handled (or trace, when given).
        app addresses a thrall in another app. See Client.call for what it returns and raises."""
        return await self._client().call(target, op, payload, timeout, idempotency_key, app, trace)

    async def cast(self, target: str, op: str, payload: Any = None,
                   idempotency_key: str | None = None, app: str | None = None,
                   trace: str | None = None) -> None:
        """Trace-propagating fire-and-forget to another thrall (GenServer.cast). See Client.cast."""
        await self._client().cast(target, op, payload, idempotency_key, app, trace)

    async def cast_confirmed(self, target: str, op: str, payload: Any = None, timeout: float = 5.0,
                             idempotency_key: str | None = None, app: str | None = None,
                             trace: str | None = None) -> None:
        """Trace-propagating cast to a durable thrall that returns only once the message is durably
        stored in the target's mailbox. See Client.cast_confirmed."""
        await self._client().cast_confirmed(target, op, payload, timeout, idempotency_key, app, trace)

    async def append(self, event: Any, dedup_key: str | None = None,
                     reject_duplicate: bool = False) -> None:
        """Persist a domain event to this thrall's event log (a JetStream publish that waits for
        the stream ack). Requires the thrall to have opted into an event log (event_log = true).
        rebuild() replays it in init. Mirrors the Go SDK ctx.Append.

        Pass dedup_key to deduplicate the event within the stream's duplicate window (via the
        Nats-Msg-Id header). By default a duplicate is a silent success, which is what the
        command-key pattern relies on. With reject_duplicate=True a duplicate raises
        DuplicateAppend instead, for a caller that must know whether its bytes were stored
        (e.g. one that chains state to the log). Without dedup_key no duplicate can occur, so
        reject_duplicate changes nothing."""
        js = self.nats.jetstream()
        headers = {_DEDUP_HEADER: dedup_key} if dedup_key else None
        ack = await js.publish(_sub_evt(self.app, self.name), _encode(event), headers=headers)
        if reject_duplicate and ack.duplicate:
            raise DuplicateAppend(dedup_key or "")

    async def start_child(self, spec: SpawnSpec, timeout: float = 5.0) -> str:
        # Ask the lord to spawn a new thrall at runtime - a child not in the manifest.
        # The lord supervises it one_for_one, outside any group strategy. Returns its name.
        reply = await _lord_control(self.nats, "spawn", spec._payload(), timeout)
        return reply["name"]

    async def stop_child(self, name: str, timeout: float = 5.0) -> None:
        # Ask the lord to drain and stop a dynamic child started via start_child.
        await _lord_control(self.nats, "stop", {"name": name}, timeout)


@dataclass
class ThrallDef:
    name: str
    init: Callable[["Ctx"], Any]
    handle_call: dict[str, CallHandler] = field(default_factory=dict)
    handle_cast: dict[str, CastHandler] = field(default_factory=dict)
    terminate: Optional[Callable[[str, Any], None]] = None
    # idempotent turns on in-memory dedup of call/cast by idempotency key (call/cast
    # idempotency_key, else the envelope id): a duplicate cast is skipped and a duplicate call
    # returns the first reply. In-memory only - it does not survive a restart. See AE-077.
    idempotent: bool = False
    # idempotency_max bounds the dedup cache (0 = a sensible default). Ignored unless idempotent.
    idempotency_max: int = 0
    # version is the thrall's self-declared build (e.g. "1.4.0"), reported in the heartbeat's
    # self-description and shown by `aether ps` / `aether describe`. It lives with the code, so it
    # answers "what actually runs here". Empty means unversioned.
    version: str = ""
    # How many call handlers run at once. Not something a thrall author sets: a thrall is a
    # GenServer (1 - one mailbox, one handler at a time, each handler's returned state replacing
    # the previous one), and the only definition that runs above that is the one def_web builds
    # for a serve handler, whose shape has no state to thread.
    _concurrency: int = field(default=1, repr=False)
    # When set, the payload a caller is answered with - as a successful reply - when a call handler
    # raises anything but Refuse or Escalate. None is the GenServer rule: a raised error is a
    # handler_error reply. Set only by def_web, like _concurrency.
    _failure_reply: Optional[Callable[[], Any]] = field(default=None, repr=False)


def def_thrall(name, init, handle_call=None, handle_cast=None, terminate=None,
               idempotent=False, idempotency_max=0, version="") -> ThrallDef:
    return ThrallDef(name, init, handle_call or {}, handle_cast or {}, terminate,
                     idempotent, idempotency_max, version)


async def _maybe(v):
    return await v if asyncio.iscoroutine(v) else v


def _ok_reply(req: dict, payload: Any) -> dict:
    return {"v": 1, "id": req.get("id"), "kind": "reply", "status": "ok", "payload": payload}


def _err_reply(req: dict, type_: str, message: str) -> dict:
    return {
        "v": 1,
        "id": req.get("id"),
        "kind": "reply",
        "status": "error",
        "error": {"type": type_, "message": message, "retryable": False},
    }


def _too_large_reply(req: dict, size: int, max_payload: int) -> dict:
    """The reply sent in place of one that did not fit a bus message. The text is part of the wire
    contract's golden fixtures, so every SDK words it the same way."""
    return _err_reply(req, ERR_REPLY_TOO_LARGE,
                      f"reply of {size} bytes does not fit one bus message (at most {max_payload} bytes)")


async def start(defn: ThrallDef) -> None:
    """Connect the thrall to the ether and run its lifecycle.

    How many call handlers may run at once is a property of the definition. Normally it is 1 - the
    GenServer every thrall is. A web thrall defined with a serve handler runs above that: its
    calls leave the mailbox for a _CallPool, and the state init returned becomes a value shared by
    every handler that the runtime never replaces (a handler's returned state is ignored, which is
    why the only way in is a handler shape that has none)."""
    url = os.environ.get("AETHER_NATS_URL")
    app = os.environ.get("AETHER_APP")
    env_name = os.environ.get("AETHER_NAME", "")
    if not url or not app:
        raise RuntimeError("missing AETHER_NATS_URL / AETHER_APP - a thrall is started via `aether up`")
    name = defn.name or env_name
    if defn.init is None:
        raise RuntimeError(f"thrall {name}: init is required")
    durable = os.environ.get("AETHER_DURABLE") == "1"
    ca = os.environ.get("AETHER_NATS_CA")
    nkey_seed = os.environ.get("AETHER_NATS_NKEY_SEED")

    nc = await nats.connect(url, **_connect_kwargs(name, ca, nkey_seed))
    ctx = Ctx(nats=nc, name=name, app=app, log=new_logger(component="thrall", app=app, name=name), singleton_epoch=(_fence_config_from_env() or {}).get("epoch", 0))
    state = await _maybe(defn.init(ctx))

    stop = asyncio.Event()
    lock = asyncio.Lock()  # serialized mailbox: 1 handler changes state at a time
    stats = _MailboxStats()
    gate = _DeadlineGate(stats, ctx.log)  # turns away calls whose caller has stopped waiting

    # Optional in-memory dedup by idempotency key. Accessed only under the mailbox lock, so it
    # needs no lock of its own. None unless the thrall opts in.
    dedup = _DedupCache(defn.idempotency_max) if defn.idempotent else None

    # The self-description attached to every heartbeat: ops derived from the handler maps (the
    # developer declares nothing), the self-declared version, and the current last error.
    call_ops = sorted(defn.handle_call.keys())
    cast_ops = sorted(defn.handle_cast.keys())
    last_err = {"msg": "", "ms": 0}

    def _set_last_error(msg: str) -> None:
        last_err["msg"] = msg
        last_err["ms"] = int(time.time() * 1000)

    concurrency = defn._concurrency

    def describe() -> dict:
        return _describe_dict(call_ops, cast_ops, defn.version, last_err, concurrency)

    async def dying_breath() -> None:
        """Publish one final heartbeat carrying the last error and flush it, so the lord learns WHY
        the thrall escalated before it sees the process exit. Used only on the crash path."""
        await _publish_heartbeat(nc, name, stats, describe)
        await nc.flush()

    async def respond(msg, e: dict, reply: dict) -> None:
        """Send the reply to call e. A reply larger than one bus message cannot be sent at all;
        dropping it would leave the caller waiting out its timeout with nothing to go on, so it is
        told what happened instead."""
        data = _encode(reply)
        try:
            await msg.respond(data)
        except MaxPayloadError:
            too_large = _too_large_reply(e, len(data), nc.max_payload)
            _set_last_error(f"{ERR_REPLY_TOO_LARGE}: {too_large['error']['message']}")
            ctx.log.error("reply too large for the bus", op=e.get("op"), trace=e.get("trace"),
                          bytes=len(data), max_payload=nc.max_payload)
            await msg.respond(_encode(too_large))

    async def answer_failed_call(msg, e: dict, trace: str, ex: Exception) -> None:
        """Answer a call whose handler raised. Shared by the mailbox and the concurrent pool, so a
        failure means the same thing on both."""
        if isinstance(ex, Escalate):
            # Reply the caller before we crash, so it learns of the restart instead of
            # hanging until timeout; the dying breath then flushes both the reply and the
            # final heartbeat (carrying the reason) before the process exits.
            await respond(msg, e, _err_reply(e, ERR_ESCALATED, ex.reason))
            _set_last_error(f"escalated: {ex.reason}")
            await dying_breath()
            ctx.log.error("handler escalated - self-terminating for restart", op=e.get("op"), reason=ex.reason)
            _exit_process(1)
            return
        if isinstance(ex, Refuse):
            # A refusal is the domain saying no, not the thrall failing: the caller gets
            # the code, the state stays as it was, and nothing is recorded as the last error.
            ctx.log.debug("call refused", op=e.get("op"), code=ex.code, trace=trace)
            await respond(msg, e, _refused_reply(e, ex))
            return
        _set_last_error(f"handler_error: {ex}")
        if defn._failure_reply is not None:
            # A web thrall answers its own failures as HTTP. An exception is the one way a handler
            # here can fail, a bug and a deliberate raise alike, so it is contained, counted and
            # logged with the request's trace and the traceback - and the thrall carries on.
            stats.panicked()
            ctx.log.error("handler failed - the request is answered with a failure, the thrall carries on",
                          op=e.get("op"), trace=trace, err=repr(ex),
                          stack="".join(traceback.format_exception(type(ex), ex, ex.__traceback__)))
            await respond(msg, e, _ok_reply(e, defn._failure_reply()))
            return
        await respond(msg, e, _err_reply(e, ERR_HANDLER, str(ex)))

    async def process_call(e: dict, msg) -> None:
        nonlocal state
        start = stats.begin()
        expired = None
        ran = False
        try:
            async with lock:
                expired = gate.drop(e)
                if expired is not None:
                    await respond(msg, e, expired)
                    return
                stats.started()
                ran = True
                ctx.trace = _or_new_trace(e.get("trace") or "")
                ctx.msg_id = e.get("id") or ""
                ctx.log.debug("handling call", op=e.get("op"), trace=ctx.trace)
                handler = defn.handle_call.get(e.get("op"))
                if handler is None:
                    await respond(msg, e, _err_reply(e, ERR_UNKNOWN_OP, f"unknown call op: {e.get('op')}"))
                    return
                dkey = _dedup_key(e) if dedup is not None else ""  # empty -> not deduped
                if dkey:
                    cached, seen = dedup.get(dkey)
                    if seen:
                        # A duplicate call: return the first reply instead of re-running the handler.
                        await respond(msg, e, _ok_reply(e, cached))
                        return
                # Only the handler is guarded: a reply that cannot be sent is not the handler
                # failing, and must not be answered (or counted) as if it were.
                try:
                    reply, next_state = await _maybe(handler(e.get("payload"), state, ctx))
                except Exception as ex:  # noqa: BLE001
                    await answer_failed_call(msg, e, ctx.trace, ex)
                    return
                state = next_state
                if dkey:
                    dedup.put(dkey, reply)  # cache only a successful reply
                await respond(msg, e, _ok_reply(e, reply))
        finally:
            if ran:
                stats.end(start)
            elif expired is None:  # a dropped call is already accounted; this one was cancelled
                stats.abandon()

    # A concurrent web thrall takes its calls off the mailbox: a pool runs up to concurrency
    # handlers at once over the state init returned. That state is captured here and never
    # reassigned, so the handlers share it; each gets its own Ctx, since trace and msg_id differ
    # per request. Idempotency dedup belongs to the mailbox and is not consulted here (def_web
    # never asks for it).
    pool = _CallPool(concurrency, gate, stats, ctx.log) if concurrency > 1 else None
    shared = state

    def pooled_call(e: dict, msg) -> None:
        async def handle() -> None:
            req_ctx = replace(ctx, trace=_or_new_trace(e.get("trace") or ""), msg_id=e.get("id") or "")
            ctx.log.debug("handling call", op=e.get("op"), trace=req_ctx.trace)
            handler = defn.handle_call.get(e.get("op"))
            if handler is None:
                await respond(msg, e, _err_reply(e, ERR_UNKNOWN_OP, f"unknown call op: {e.get('op')}"))
                return
            try:
                reply, _ = await _maybe(handler(e.get("payload"), shared, req_ctx))
            except Exception as ex:  # noqa: BLE001
                await answer_failed_call(msg, e, req_ctx.trace, ex)
                return
            # Outside the guard: a send that fails is not a handler failure.
            await respond(msg, e, _ok_reply(e, reply))

        pool.submit(e, lambda reply: respond(msg, e, reply), handle)

    async def on_call(e: dict, msg) -> None:
        """Where a received call goes: the pool (which returns at once) or the mailbox."""
        if pool is not None:
            pooled_call(e, msg)
        else:
            await process_call(e, msg)

    # ack_durable acknowledges the source JetStream message (durable cast); None for a
    # non-durable core cast, which needs no ack. On escalation the poison cast is acked before
    # the crash, so it is not redelivered into a loop after the restart.
    async def process_cast(e: dict, ack_durable: Optional[Callable[[], Any]] = None) -> None:
        nonlocal state
        start = stats.begin()
        ran = False
        try:
            async with lock:
                stats.started()
                ran = True
                ctx.trace = _or_new_trace(e.get("trace") or "")
                ctx.msg_id = e.get("id") or ""
                ctx.log.debug("handling cast", op=e.get("op"), trace=ctx.trace)
                handler = defn.handle_cast.get(e.get("op"))
                if handler is not None:
                    dkey = _dedup_key(e) if dedup is not None else ""  # empty -> not deduped
                    if dkey:
                        _, seen = dedup.get(dkey)
                        if seen:
                            return  # already processed; a durable cast is acked by the consume loop
                    try:
                        state = await _maybe(handler(e.get("payload"), state, ctx))
                        if dkey:
                            dedup.put(dkey, None)  # mark processed only after success
                    except Escalate as esc:
                        # Ack the poison cast before crashing so JetStream does not redeliver it
                        # into a crash loop; a non-durable cast (ack_durable None) is dropped.
                        if ack_durable is not None:
                            await ack_durable()
                        _set_last_error(f"escalated: {esc.reason}")
                        await dying_breath()  # let the lord record the reason before the process dies
                        ctx.log.error("cast handler escalated - self-terminating for restart", op=e.get("op"), reason=esc.reason)
                        _exit_process(1)
                        return
                    except Refuse as refusal:
                        # Nobody waits for a cast, so a refused one is only noted: a normal
                        # outcome, not a failure, and the state stays as it was.
                        ctx.log.info("cast refused", op=e.get("op"), code=refusal.code, reason=refusal.message)
                    except Exception as ex:  # noqa: BLE001
                        _set_last_error(f"handler_error: {ex}")
                        ctx.log.error("cast handler failed", op=e.get("op"), err=str(ex))
        finally:
            if ran:
                stats.end(start)
            else:
                stats.abandon()

    tasks: list[asyncio.Task] = []
    inbound: list = []  # the core subscriptions messages are read from; a drain closes them first

    if durable:
        # Durable: call/info over core (synchronous), cast via a durable JetStream consumer.
        call_sub = await nc.subscribe(_sub_call(app, name))
        info_sub = await nc.subscribe(_sub_info(app, name))
        inbound += [call_sub, info_sub]

        async def call_loop() -> None:
            async for msg in call_sub.messages:
                await on_call(_decode(msg.data), msg)

        async def info_loop() -> None:
            async for _msg in info_sub.messages:
                pass  # TODO handle_info

        tasks += [asyncio.create_task(c()) for c in (call_loop, info_loop)]
        tasks.append(asyncio.create_task(_cast_pull_loop(nc, app, name, stop, process_cast)))
    else:
        # Non-durable: a single wildcard subscription (call/cast/info) -> FIFO.
        data_sub = await nc.subscribe(_sub_data(app, name))
        inbound.append(data_sub)

        async def data_loop() -> None:
            async for msg in data_sub.messages:
                verb = msg.subject.rsplit(".", 1)[1]
                e = _decode(msg.data)
                if verb == "call":
                    await on_call(e, msg)
                elif verb == "cast":
                    await process_cast(e)

        tasks.append(asyncio.create_task(data_loop()))

    # ctl: controlled shutdown from the lord (drain / shutdown)
    ctl_sub = await nc.subscribe(_sub_ctl(name))

    async def ctl_loop() -> None:
        async for msg in ctl_sub.messages:
            e = _decode(msg.data)
            if e.get("op") in ("drain", "shutdown"):
                # Stop reading first, as the Go SDK does: with the subscriptions closed nothing new
                # is taken (a caller is told at once that nobody is listening, instead of waiting
                # for a reply that will not come). Then finish what was already taken - the pooled
                # calls that are running or waiting for a slot, then the handler holding the
                # mailbox - and flush the replies before the connection goes.
                for sub in inbound:
                    await sub.unsubscribe()
                if pool is not None:
                    await pool.drain()
                async with lock:
                    if defn.terminate:
                        defn.terminate(e.get("op"), state)
                await nc.flush()
                stop.set()
                return

    async def heartbeat() -> None:
        interval = _heartbeat_interval()  # lord-configured interval (default 2.0s)
        while not stop.is_set():
            await _publish_heartbeat(nc, name, stats, describe)
            try:
                await asyncio.wait_for(stop.wait(), timeout=interval)
            except asyncio.TimeoutError:
                pass

    tasks += [asyncio.create_task(c()) for c in (ctl_loop, heartbeat)]

    fence_task = await _start_fencing_if_singleton(nc, name, ctx.log, stop)
    if fence_task is not None:
        tasks.append(fence_task)
    lord_fence_task = await _start_lord_liveness_fencing(nc, name, ctx.log, stop)
    if lord_fence_task is not None:
        tasks.append(lord_fence_task)

    await stop.wait()
    for t in tasks:
        t.cancel()
    await nc.drain()


def run(defn: ThrallDef) -> None:
    """Convenient entry point: asyncio.run(start(defn))."""
    asyncio.run(start(defn))


# --- Web thrall (HTTP wire contract, mirrors internal/wire/http.go and the TS SDK) ---
# A web thrall is an ordinary genserver whose single operation is a whole HTTP request/response
# (op http_request); it never owns a socket. A separate ingress translates HTTP <-> envelope and
# calls it over NATS. The body is a base64 string (the Go source carries it as []byte, which
# marshals to base64), so the contract is binary-safe and identical across languages. Headers
# mirror http.Header (a key maps to one or more values). Query is the raw query string without the
# leading '?'.
#
# host, scheme and client_ip are the facts only the ingress can vouch for: the host the request was
# addressed to (as the client sent it, port included when there was one), "http" or "https" as the
# client reached the site, and the client's IP address (no port). The ingress derives them from its
# own connection and from the reverse proxies it is configured to trust, so read these rather than
# X-Forwarded-* headers. An ingress that predates them leaves them out; an empty value means "not
# stated", never a trusted default - do not rate-limit or authorize on an empty client_ip.

OP_HTTP_REQUEST = "http_request"


@dataclass
class HTTPRequest:
    method: str
    path: str
    query: str = ""
    headers: dict[str, list[str]] = field(default_factory=dict)
    body: str = ""  # base64
    host: str = ""
    scheme: str = ""
    client_ip: str = ""

    @staticmethod
    def from_wire(d: dict) -> "HTTPRequest":
        return HTTPRequest(
            method=d.get("method", ""),
            path=d.get("path", ""),
            query=d.get("query", "") or "",
            headers=d.get("headers", {}) or {},
            body=d.get("body", "") or "",
            host=d.get("host", "") or "",
            scheme=d.get("scheme", "") or "",
            client_ip=d.get("client_ip", "") or "",
        )

    def to_wire(self) -> dict:
        out: dict = {"method": self.method, "path": self.path}
        if self.query:
            out["query"] = self.query
        if self.host:
            out["host"] = self.host
        if self.scheme:
            out["scheme"] = self.scheme
        if self.client_ip:
            out["client_ip"] = self.client_ip
        if self.headers:
            out["headers"] = self.headers
        if self.body:
            out["body"] = self.body
        return out

    def body_bytes(self) -> bytes:
        return base64.b64decode(self.body) if self.body else b""

    def body_text(self) -> str:
        return self.body_bytes().decode("utf-8")


@dataclass
class HTTPResponse:
    status: int
    headers: dict[str, list[str]] = field(default_factory=dict)
    body: str = ""  # base64

    @staticmethod
    def from_wire(d: dict) -> "HTTPResponse":
        return HTTPResponse(
            status=d.get("status", 0),
            headers=d.get("headers", {}) or {},
            body=d.get("body", "") or "",
        )

    def to_wire(self) -> dict:
        out: dict = {"status": self.status}
        if self.headers:
            out["headers"] = self.headers
        if self.body:
            out["body"] = self.body
        return out

    def body_bytes(self) -> bytes:
        return base64.b64decode(self.body) if self.body else b""

    def body_text(self) -> str:
        return self.body_bytes().decode("utf-8")


def header(key: str, value: str) -> dict[str, list[str]]:
    """Build a single-value header map, the common case when constructing a response."""
    return {key: [value]}


def _encode_body(text: str) -> str:
    return base64.b64encode(text.encode("utf-8")).decode("ascii")


def text_response(status: int, text: str) -> HTTPResponse:
    """A plain-text response with a text/plain content type."""
    return HTTPResponse(status, header("Content-Type", "text/plain; charset=utf-8"), _encode_body(text))


def html_response(status: int, html: str) -> HTTPResponse:
    """An HTML response with a text/html content type."""
    return HTTPResponse(status, header("Content-Type", "text/html; charset=utf-8"), _encode_body(html))


def json_response(status: int, value: Any) -> HTTPResponse:
    """A JSON response with an application/json content type. The body is compact JSON, matching
    the Go JSONResponse byte form."""
    body = json.dumps(value, separators=(",", ":"))
    return HTTPResponse(status, header("Content-Type", "application/json"), _encode_body(body))


# A web thrall is written in one of two shapes, and the shape decides how its requests run:
#
#   - handle threads a state through the requests, GenServer style: each request gets the state
#     the previous one returned. That only means something one request at a time, so a handle
#     thrall is always serialized by the mailbox - a slow request holds every other one, and an
#     async handler does not interleave with the next request either.
#   - serve has no next state, and up to `concurrency` of its requests run at the same time.
#
# WebHandler is the handle shape: (req: HTTPRequest, state, ctx) -> (resp: HTTPResponse, new_state).
# It mirrors the call shape, so a web thrall can hold state across requests, serialized by the mailbox.
WebHandler = Callable[["HTTPRequest", Any, "Ctx"], Any]

# WebServer is the serve shape: (req: HTTPRequest, shared, ctx) -> resp: HTTPResponse. Requests are
# served concurrently - interleaved at their awaits on the one event loop - so the mailbox no
# longer stands between them:
#
#   - shared is the one value init built, handed to every request. The runtime never replaces it
#     (there is no "next state" to return), so what it holds after init is what every request
#     sees. Treat it as read-only, or keep every change to it within one stretch without an await
#     (or under your own asyncio.Lock): two requests cannot interleave between awaits, but a read,
#     an await and then a write based on that read is a lost update waiting to happen.
#   - State that must change one request at a time belongs in an ordinary thrall that the handler
#     calls: its mailbox is the lock, and that is what a GenServer is for.
#   - ctx is this request's own (its trace and msg_id are the request's); do not keep it or share
#     it with another request.
#   - Requests are independent: nothing orders one against another, not even two from one client.
#   - A handler that blocks the event loop (time.sleep, a synchronous client) still stops every
#     other request: concurrency is between awaits, not between threads.
WebServer = Callable[["HTTPRequest", Any, "Ctx"], Any]

# How many requests a serve web thrall handles at once when concurrency is left at 0. A request
# mostly waits on calls to other thralls, so the number bounds how many of those are in flight, not
# CPU: high enough that a few slow requests do not hold up the rest of a site, low enough that a
# stalled dependency cannot be flooded. The same default as the Go and TS SDKs.
DEFAULT_WEB_CONCURRENCY = 32


def _web_call_handler(handle: WebHandler) -> CallHandler:
    """Adapt a handle-shape HTTP handler to a thrall call handler: decode the http_request payload
    into an HTTPRequest, run the handler, and return the HTTPResponse as the reply. Factored out
    so it is unit-testable without a NATS connection."""
    async def _handler(payload: Any, state: Any, ctx: "Ctx"):
        req = HTTPRequest.from_wire(payload or {})
        resp, next_state = await _maybe(handle(req, state, ctx))
        return _as_response(resp).to_wire(), next_state

    return _handler


def _as_response(resp: Any) -> "HTTPResponse":
    """Insist that a web handler returned a response. Without it a handler that forgot its return
    would fail on an attribute of None, which says nothing about what went wrong."""
    if not isinstance(resp, HTTPResponse):
        raise TypeError("the web handler did not return an HTTPResponse")
    return resp


def _internal_server_error() -> dict:
    """What a web thrall answers when its handler fails: a bare 500 that says nothing about the
    inside of the node. The cause is in the thrall's log under the request's trace, which the
    ingress returns to the client as X-Aether-Trace."""
    return text_response(500, "Internal Server Error").to_wire()


def _web_serve_handler(serve: WebServer) -> CallHandler:
    """Adapt a serve-shape HTTP handler to a thrall call handler. The state it is given is the
    shared value, and it is handed back as it came: a serve handler has no next state, whether its
    requests run through the pool or (at concurrency 1) through the mailbox."""
    async def _handler(payload: Any, shared: Any, ctx: "Ctx"):
        req = HTTPRequest.from_wire(payload or {})
        resp = await _maybe(serve(req, shared, ctx))
        return _as_response(resp).to_wire(), shared

    return _handler


def _web_concurrency(name: str, handle, serve, concurrency) -> int:
    """Validate a web definition and return how many requests it serves at once."""
    who = f"web thrall {name}"
    if handle is None and serve is None:
        raise ValueError(f"{who}: one of handle and serve is required")
    if handle is not None and serve is not None:
        raise ValueError(f"{who}: handle and serve are two ways to write the same thrall - set one")
    if isinstance(concurrency, bool) or not isinstance(concurrency, int) or concurrency < 0:
        raise ValueError(f"{who}: concurrency must be a non-negative integer, got {concurrency!r}")
    if handle is not None and concurrency > 1:
        raise ValueError(f"{who}: concurrency {concurrency} needs serve - handle threads its state from "
                         "one request to the next, which only works one request at a time")
    if handle is not None:
        return 1
    return DEFAULT_WEB_CONCURRENCY if concurrency == 0 else concurrency


def def_web(name="", init=None, handle=None, version="", serve=None, concurrency=0) -> ThrallDef:
    """Build a ThrallDef that answers http_request with the given handler. Exactly one of handle
    (serialized, threads its state) and serve (concurrent, shares the value init returned) is
    required; init is optional (the state defaults to None, the common stateless case).

    concurrency is the most requests a serve thrall handles at the same time; further requests
    wait for a free slot and are dropped unexecuted if their caller's deadline passes first. 0
    means DEFAULT_WEB_CONCURRENCY; 1 serializes the requests through the mailbox, exactly as handle
    does. It applies to serve only: with handle it is a mistake this function refuses rather than
    ignores. The definition carries the result, so start(def_web(...)) and start_web(...) are the
    same thing.

    A failing handler costs one request, in either shape. A web thrall answers its own failures as
    HTTP, the way it answers its own "no": a handler that raises (or returns something that is not
    an HTTPResponse) is answered with a 500, the error is logged with the request's trace and its
    traceback, counted (panics_total on the heartbeat, aether_panics_total on the lord) and becomes
    the thrall's last error - and the thrall keeps serving. With handle the state stays what it was
    before the request. Refuse and Escalate keep their meaning: an error reply of that type, and
    for Escalate the crash it asks for. Only the handler's own coroutine is covered: a task the
    handler started and did not await fails outside the request."""
    limit = _web_concurrency(name, handle, serve, concurrency)
    init_fn = init if init is not None else (lambda ctx: None)
    handler = _web_serve_handler(serve) if serve is not None else _web_call_handler(handle)
    defn = def_thrall(name=name, init=init_fn, handle_call={OP_HTTP_REQUEST: handler}, version=version)
    defn._concurrency = limit
    defn._failure_reply = _internal_server_error
    return defn


async def start_web(name="", init=None, handle=None, version="", serve=None, concurrency=0) -> None:
    """Connect a web thrall to the ether and run its lifecycle - a thin wrapper over start."""
    await start(def_web(name=name, init=init, handle=handle, version=version, serve=serve,
                        concurrency=concurrency))


def run_web(name="", init=None, handle=None, version="", serve=None, concurrency=0) -> None:
    """Convenient entry point: asyncio.run(start_web(...))."""
    asyncio.run(start_web(name=name, init=init, handle=handle, version=version, serve=serve,
                          concurrency=concurrency))


# --- FSM behaviour (mirrors the Go StartFSM and TS startFSM; an OTP gen_statem analogue) ---
# A finite state machine: always in exactly one named state, dispatching an incoming message to
# the current state's reaction for that op. Events on the wire are ordinary call/cast (the
# envelope is unchanged), so FSM thralls interoperate with GenServer callers.

_FSM_STATE_OP = "_state"  # reserved call op the machine answers with its current state


@dataclass
class Event:
    op: str
    payload: Any
    kind: str  # call | cast | timeout


@dataclass
class StateTimeout:
    after: float  # seconds (asyncio-native; the Go/TS SDKs use their own time units)
    op: str


@dataclass
class Outcome:
    data: Any
    next: Optional[str] = None
    reply: Any = None
    timeout: Optional[StateTimeout] = None


@dataclass
class Reaction:
    fn: Callable  # (Event, data, ctx) -> Outcome (sync or async)
    guard: Optional[Callable] = None  # (data, Event) -> bool; absent = always


@dataclass
class State:
    on: dict  # op -> Reaction
    timeout: Optional[StateTimeout] = None


@dataclass
class FSM:
    name: str
    initial: str
    init: Callable  # (ctx) -> data
    states: dict  # state -> State
    terminate: Optional[Callable] = None  # (reason, state, data)
    # version: self-declared build, reported in the heartbeat's self-description. Empty = unversioned.
    version: str = ""


def def_fsm(name, initial, init, states, terminate=None, version="") -> FSM:
    return FSM(name, initial, init, states, terminate, version)


def _fsm_describe(defn: "FSM") -> dict:
    """Build an FSM's self-description: the union of every state's reaction ops (each dispatchable as
    a call or a cast, so it appears in both sets), plus the reserved _state call op."""
    events = sorted({op for st in defn.states.values() for op in st.on.keys()})
    call_ops = sorted([*events, _FSM_STATE_OP])
    return _describe_dict(call_ops, events, defn.version)


class _Machine:
    """Serialized state-machine core, independent of NATS (so it is unit-testable). All state
    mutation happens under one asyncio lock, so events never interleave; a state timeout is
    delivered as an event into the same lock via a generation-guarded timer."""

    def __init__(self, defn: FSM, ctx: "Ctx", data: Any, log: Any):
        self.defn = defn
        self.ctx = ctx
        self.log = log
        self.cur = defn.initial
        self.data = data
        self._lock = asyncio.Lock()
        self._stats = _MailboxStats()
        self._gate = _DeadlineGate(self._stats, log)  # turns away calls whose caller stopped waiting
        self._timeout_gen = 0
        self._timer = None

    def state(self) -> str:
        return self.cur

    def snapshot(self) -> dict:
        return self._stats.snapshot()

    async def send(self, ev: Event, req=None, respond=None, gen=None) -> None:
        start = self._stats.begin()
        expired = None
        ran = False
        try:
            async with self._lock:
                if ev.kind == "call" and req is not None and respond is not None:
                    expired = self._gate.drop(req)
                    if expired is not None:
                        respond(expired)  # a call whose caller has given up never becomes an event
                        return
                self._stats.started()
                ran = True
                if gen is not None and gen != self._timeout_gen:
                    return  # superseded timeout
                await self._dispatch(ev, req, respond)
        finally:
            if ran:
                self._stats.end(start)
            elif expired is None:  # a dropped call is already accounted; this one was cancelled
                self._stats.abandon()

    async def _dispatch(self, ev: Event, req, respond) -> None:
        self.ctx.trace = _or_new_trace("" if ev.kind == "timeout" else ((req or {}).get("trace") or ""))
        self.ctx.msg_id = (req or {}).get("id") or ""
        self.log.debug("fsm event", state=self.cur, op=ev.op, kind=ev.kind, trace=self.ctx.trace)

        if ev.kind == "call" and ev.op == _FSM_STATE_OP:
            if respond is not None and req is not None:
                respond(_ok_reply(req, {"state": self.cur}))
            return

        st = self.defn.states.get(self.cur)
        r = st.on.get(ev.op) if st else None
        if r is None:
            self._unhandled(ev, req, respond, "no_transition", f"no transition for op {ev.op} in state {self.cur}")
            return
        if r.guard is not None and not r.guard(self.data, ev):
            self._unhandled(ev, req, respond, "guard_rejected", f"guard rejected op {ev.op} in state {self.cur}")
            return

        try:
            out = await _maybe(r.fn(ev, self.data, self.ctx))
        except Refuse as refusal:
            # The reaction declined the event by a domain rule: no transition, no data change, and
            # (unlike a failure) nothing to report as an error.
            self.log.debug("fsm event refused", state=self.cur, op=ev.op, code=refusal.code)
            if respond is not None and req is not None:
                respond(_refused_reply(req, refusal))
            return
        except Exception as ex:  # noqa: BLE001
            self.log.error("fsm handler failed", state=self.cur, op=ev.op, err=str(ex))
            if respond is not None and req is not None:
                respond(_err_reply(req, ERR_HANDLER, str(ex)))
            return

        self.data = out.data
        if respond is not None and req is not None:
            respond(_ok_reply(req, out.reply))
        if out.next and out.next != self.cur:
            self._enter(out.next, out.timeout)
        elif out.timeout is not None:
            self._arm(out.timeout)

    def _unhandled(self, ev, req, respond, typ, message):
        self.log.warn("fsm unhandled event", state=self.cur, op=ev.op, kind=ev.kind, reason=typ)
        if respond is not None and req is not None:
            respond(_err_reply(req, typ, message))

    def _enter(self, nxt, override):
        frm = self.cur
        if nxt not in self.defn.states:
            self.log.warn("fsm transition to unknown state", **{"from": frm, "to": nxt})
        self.cur = nxt
        self.log.info("fsm transition", **{"from": frm, "to": nxt})
        to = override if override is not None else self.defn.states.get(nxt, State(on={})).timeout
        self._arm(to)

    def _arm(self, to):
        self._timeout_gen += 1
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None
        if to is None:
            return
        gen = self._timeout_gen
        op = to.op
        loop = asyncio.get_running_loop()
        self._timer = loop.call_later(
            to.after,
            lambda: asyncio.create_task(self.send(Event(op=op, payload={}, kind="timeout"), None, None, gen)),
        )

    def arm_initial(self):
        """Arm the initial state's timeout. Called once from within the running loop."""
        self._arm(self.defn.states.get(self.cur, State(on={})).timeout)

    def stop(self):
        self._timeout_gen += 1
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None


async def start_fsm(defn: FSM) -> None:
    """Connect a state-machine thrall to the ether and run its lifecycle."""
    url = os.environ.get("AETHER_NATS_URL")
    app = os.environ.get("AETHER_APP")
    env_name = os.environ.get("AETHER_NAME", "")
    if not url or not app:
        raise RuntimeError("missing AETHER_NATS_URL / AETHER_APP - a thrall is started via `aether up`")
    name = defn.name or env_name
    if not defn.initial:
        raise RuntimeError(f"fsm {name}: initial state is required")
    if defn.init is None:
        raise RuntimeError(f"fsm {name}: init is required")
    if defn.initial not in defn.states:
        raise RuntimeError(f"fsm {name}: initial state {defn.initial} is not in states")
    durable = os.environ.get("AETHER_DURABLE") == "1"
    ca = os.environ.get("AETHER_NATS_CA")
    nkey_seed = os.environ.get("AETHER_NATS_NKEY_SEED")

    nc = await nats.connect(url, **_connect_kwargs(name, ca, nkey_seed))
    ctx = Ctx(nats=nc, name=name, app=app, log=new_logger(component="thrall", app=app, name=name), singleton_epoch=(_fence_config_from_env() or {}).get("epoch", 0))
    data = await _maybe(defn.init(ctx))
    m = _Machine(defn, ctx, data, ctx.log)
    m.arm_initial()

    stop = asyncio.Event()

    async def on_call(e: dict, msg) -> None:
        box: dict = {}
        await m.send(Event(op=e.get("op"), payload=e.get("payload"), kind="call"), e, lambda reply: box.__setitem__("r", reply))
        if "r" in box:
            await msg.respond(_encode(box["r"]))

    async def on_cast(e: dict) -> None:
        await m.send(Event(op=e.get("op"), payload=e.get("payload"), kind="cast"), e, None)

    tasks: list[asyncio.Task] = []

    if durable:
        call_sub = await nc.subscribe(_sub_call(app, name))
        info_sub = await nc.subscribe(_sub_info(app, name))

        async def call_loop() -> None:
            async for msg in call_sub.messages:
                await on_call(_decode(msg.data), msg)

        async def info_loop() -> None:
            async for _msg in info_sub.messages:
                pass  # info is out-of-band; not an FSM event yet

        tasks += [asyncio.create_task(c()) for c in (call_loop, info_loop)]
        tasks.append(asyncio.create_task(_cast_pull_loop(nc, app, name, stop, on_cast)))
    else:
        data_sub = await nc.subscribe(_sub_data(app, name))

        async def data_loop() -> None:
            async for msg in data_sub.messages:
                verb = msg.subject.rsplit(".", 1)[1]
                e = _decode(msg.data)
                if verb == "call":
                    await on_call(e, msg)
                elif verb == "cast":
                    await on_cast(e)

        tasks.append(asyncio.create_task(data_loop()))

    ctl_sub = await nc.subscribe(_sub_ctl(name))

    async def ctl_loop() -> None:
        async for msg in ctl_sub.messages:
            e = _decode(msg.data)
            if e.get("op") in ("drain", "shutdown"):
                m.stop()
                if defn.terminate:
                    defn.terminate(e.get("op"), m.state(), m.data)
                stop.set()
                return

    async def heartbeat() -> None:
        interval = _heartbeat_interval()  # lord-configured interval (default 2.0s)
        while not stop.is_set():
            await _publish_heartbeat(nc, name, m, lambda: _fsm_describe(defn))
            try:
                await asyncio.wait_for(stop.wait(), timeout=interval)
            except asyncio.TimeoutError:
                pass

    tasks += [asyncio.create_task(c()) for c in (ctl_loop, heartbeat)]

    fence_task = await _start_fencing_if_singleton(nc, name, ctx.log, stop)
    if fence_task is not None:
        tasks.append(fence_task)
    lord_fence_task = await _start_lord_liveness_fencing(nc, name, ctx.log, stop)
    if lord_fence_task is not None:
        tasks.append(lord_fence_task)

    await stop.wait()
    for t in tasks:
        t.cancel()
    await nc.drain()


def run_fsm(defn: FSM) -> None:
    """Convenient entry point: asyncio.run(start_fsm(defn))."""
    asyncio.run(start_fsm(defn))


# --- event manager behaviour (gen_event; mirrors the Go StartEvent and TS startEvent) ---
# An event manager holds an ordered set of handlers. One async event (a cast to the manager's
# name) is dispatched to EVERY handler in registration order on the same serialized mailbox, and
# each handler keeps its own state - what raw NATS fan-out (N independent subscribers) does NOT
# give. A handler that raises is logged and skipped; the others still run. v1: handlers are
# static, events are async (a call is answered with an error). Events reuse the FSM Event shape.


@dataclass
class Handler:
    handle_event: Callable  # (Event, state, ctx) -> state (sync or async)
    init: Optional[Callable] = None  # (ctx) -> state; absent = None initial state


@dataclass
class EventManager:
    name: str
    handlers: dict  # name -> Handler (insertion order = registration/dispatch order)
    terminate: Optional[Callable] = None  # (reason)
    # version: self-declared build, reported in the heartbeat's self-description. Empty = unversioned.
    version: str = ""


def def_event(name, handlers, terminate=None, version="") -> EventManager:
    return EventManager(name, handlers, terminate, version)


class _EventBus:
    """Serialized fan-out core, independent of NATS (so it is unit-testable). All handler state
    mutation happens under one asyncio lock, so events never interleave and each handler keeps its
    state to itself."""

    def __init__(self, defn: EventManager, ctx: "Ctx", states: dict, log: Any):
        self.defn = defn
        self.ctx = ctx
        self.log = log
        self.states = states  # name -> state
        self._lock = asyncio.Lock()
        self._stats = _MailboxStats()

    def snapshot(self) -> dict:
        return self._stats.snapshot()

    async def send(self, ev: Event, trace: str = "") -> None:
        start = self._stats.begin()
        ran = False
        try:
            async with self._lock:
                self._stats.started()
                ran = True
                await self._dispatch(ev, trace)
        finally:
            if ran:
                self._stats.end(start)
            else:
                self._stats.abandon()

    async def _dispatch(self, ev: Event, trace: str) -> None:
        self.ctx.trace = _or_new_trace(trace or "")
        self.log.debug("event", op=ev.op, handlers=len(self.defn.handlers), trace=self.ctx.trace)
        for hname, h in self.defn.handlers.items():
            try:
                # On success the handler's state advances; a raise leaves it unchanged and is
                # isolated so the remaining handlers still process the event.
                self.states[hname] = await _maybe(h.handle_event(ev, self.states.get(hname), self.ctx))
            except Exception as ex:  # noqa: BLE001
                self.log.error("event handler failed", handler=hname, op=ev.op, err=str(ex))


async def start_event(defn: EventManager) -> None:
    """Connect an event-manager thrall to the ether and run its lifecycle."""
    url = os.environ.get("AETHER_NATS_URL")
    app = os.environ.get("AETHER_APP")
    env_name = os.environ.get("AETHER_NAME", "")
    if not url or not app:
        raise RuntimeError("missing AETHER_NATS_URL / AETHER_APP - a thrall is started via `aether up`")
    name = defn.name or env_name
    if not defn.handlers:
        raise RuntimeError(f"event manager {name}: at least one handler is required")
    for hname, h in defn.handlers.items():
        if not callable(getattr(h, "handle_event", None)):
            raise RuntimeError(f"event manager {name}: handler {hname} has no handle_event")
    durable = os.environ.get("AETHER_DURABLE") == "1"
    ca = os.environ.get("AETHER_NATS_CA")
    nkey_seed = os.environ.get("AETHER_NATS_NKEY_SEED")

    nc = await nats.connect(url, **_connect_kwargs(name, ca, nkey_seed))
    ctx = Ctx(nats=nc, name=name, app=app, log=new_logger(component="thrall", app=app, name=name), singleton_epoch=(_fence_config_from_env() or {}).get("epoch", 0))
    states: dict = {}
    for hname, h in defn.handlers.items():
        states[hname] = await _maybe(h.init(ctx)) if h.init is not None else None
    bus = _EventBus(defn, ctx, states, ctx.log)

    stop = asyncio.Event()

    async def on_cast(e: dict) -> None:
        await bus.send(Event(op=e.get("op"), payload=e.get("payload"), kind="cast"), (e or {}).get("trace") or "")

    async def on_call(e: dict, msg) -> None:
        # v1 events are async: answer a call with an error rather than a silent timeout.
        await msg.respond(_encode(_err_reply(e, "events_async", "event manager is async: use cast, not call")))

    tasks: list[asyncio.Task] = []

    if durable:
        call_sub = await nc.subscribe(_sub_call(app, name))
        info_sub = await nc.subscribe(_sub_info(app, name))

        async def call_loop() -> None:
            async for msg in call_sub.messages:
                await on_call(_decode(msg.data), msg)

        async def info_loop() -> None:
            async for _msg in info_sub.messages:
                pass  # info is out-of-band; not an event yet

        tasks += [asyncio.create_task(c()) for c in (call_loop, info_loop)]
        tasks.append(asyncio.create_task(_cast_pull_loop(nc, app, name, stop, on_cast)))
    else:
        data_sub = await nc.subscribe(_sub_data(app, name))

        async def data_loop() -> None:
            async for msg in data_sub.messages:
                verb = msg.subject.rsplit(".", 1)[1]
                e = _decode(msg.data)
                if verb == "call":
                    await on_call(e, msg)
                elif verb == "cast":
                    await on_cast(e)

        tasks.append(asyncio.create_task(data_loop()))

    ctl_sub = await nc.subscribe(_sub_ctl(name))

    async def ctl_loop() -> None:
        async for msg in ctl_sub.messages:
            e = _decode(msg.data)
            if e.get("op") in ("drain", "shutdown"):
                if defn.terminate:
                    defn.terminate(e.get("op"))
                stop.set()
                return

    async def heartbeat() -> None:
        interval = _heartbeat_interval()  # lord-configured interval (default 2.0s)
        while not stop.is_set():
            # An event manager fans every event out to all handlers, so it declares no per-op
            # contract; its self-description carries only the version.
            await _publish_heartbeat(nc, name, bus, lambda: _describe_dict([], [], defn.version))
            try:
                await asyncio.wait_for(stop.wait(), timeout=interval)
            except asyncio.TimeoutError:
                pass

    tasks += [asyncio.create_task(c()) for c in (ctl_loop, heartbeat)]

    fence_task = await _start_fencing_if_singleton(nc, name, ctx.log, stop)
    if fence_task is not None:
        tasks.append(fence_task)
    lord_fence_task = await _start_lord_liveness_fencing(nc, name, ctx.log, stop)
    if lord_fence_task is not None:
        tasks.append(lord_fence_task)

    await stop.wait()
    for t in tasks:
        t.cancel()
    await nc.drain()


def run_event(defn: EventManager) -> None:
    """Convenient entry point: asyncio.run(start_event(defn))."""
    asyncio.run(start_event(defn))


# --- event-sourced rebuild (mirrors the Go/TS SDKs) ---

# How many events a replay fetches from its consumer at once.
_REPLAY_BATCH = 256
# How long (seconds) a replay waits for the next batch before it asks the replay consumer
# whether anything is left to deliver.
_REPLAY_FETCH_TIMEOUT = 5.0
# How long (seconds) the server keeps the ephemeral replay consumer without an outstanding
# fetch. The server default (5 s) is shorter than a slow fold may need for a whole batch, and a
# consumer deleted mid-replay would fail the replay.
_REPLAY_INACTIVE_THRESHOLD = 30.0


async def rebuild(ctx: "Ctx", initial: Any, fold: Callable) -> Any:
    """Reconstruct state by replaying the event log in order from the beginning. Call it from
    init: reads every persisted event (DeliverAll) into fold, starting from `initial`, and
    returns the reconstructed state. An empty log, or one whose retention purged every event,
    yields `initial`. The fold must be idempotent (the log is at-least-once). fold(event, state)
    may be sync or async.

    The replay ends at the log's last sequence as captured at the start, or as soon as no event
    is left to deliver, so a log whose tail was deleted ends at once instead of waiting for a
    fetch to time out. When no event arrives for 5 s, rebuild asks the replay consumer whether
    anything is left: a log purged (or cut short) during the replay has nothing left and the
    replay is complete. Otherwise, or when reading fails, rebuild raises ReplayIncomplete rather
    than returning partial state."""
    return await _replay_event_log(ctx, initial, fold, _REPLAY_FETCH_TIMEOUT)


async def _replay_event_log(ctx: "Ctx", initial: Any, fold: Callable, fetch_timeout: float) -> Any:
    """rebuild with the fetch timeout as a parameter, so tests of a stalled or cut-short replay
    need not sit out the production wait."""
    js = ctx.nats.jetstream()
    stream = _stream_evt(ctx.app, ctx.name)
    try:
        info = await js.stream_info(stream)
    except Exception as ex:  # noqa: BLE001
        raise RuntimeError(f"event log stream {stream} (is event_log enabled?): {ex}")
    last = info.state.last_seq
    # Nothing to replay: an empty log, or one whose retention has purged every message.
    if last == 0 or info.state.messages == 0:
        return initial

    psub = await js.pull_subscribe(
        _sub_evt(ctx.app, ctx.name),
        durable=None,  # ephemeral: a one-shot replay consumer
        stream=stream,
        config=ConsumerConfig(
            deliver_policy=DeliverPolicy.ALL,
            ack_policy=AckPolicy.NONE,
            inactive_threshold=_REPLAY_INACTIVE_THRESHOLD,
        ),
    )
    try:
        # The log emptied between the stream info and the consumer (purged or deleted meanwhile).
        if _replay_drained(await psub.consumer_info(), 0):
            return initial
        state = initial
        seq = 0  # stream sequence of the last folded event
        delivered = 0  # consumer (delivery) sequence of the last folded event
        while True:
            try:
                msgs = await psub.fetch(_REPLAY_BATCH, timeout=fetch_timeout)
            except asyncio.TimeoutError as ex:
                # Nothing arrived in time. A log purged, or whose remaining tail was deleted,
                # during the replay has nothing left to deliver, although the num_pending of the
                # events already fetched still counted the removed ones: the consumer knows.
                waited = f"no event for {fetch_timeout} s"
                try:
                    consumer = await psub.consumer_info()
                except Exception as info_ex:  # noqa: BLE001  (consumer gone, lost connection)
                    raise ReplayIncomplete(
                        stream, seq, last, f"{waited}, and the replay consumer could not be checked: {info_ex!r}"
                    ) from info_ex
                if _replay_drained(consumer, delivered):
                    return state
                raise ReplayIncomplete(
                    stream, seq, last, f"{waited}, with {consumer.num_pending} events still to deliver"
                ) from ex
            except Exception as ex:  # noqa: BLE001  (deleted consumer, lost connection)
                raise ReplayIncomplete(stream, seq, last, f"fetch: {ex!r}") from ex
            for msg in msgs:
                state = await _maybe(fold(json.loads(msg.data), state))
                seq = msg.metadata.sequence.stream
                delivered = msg.metadata.sequence.consumer
                # num_pending counts only events still stored after this one, so a deleted tail
                # ends the replay here rather than at `last`, which will never be delivered.
                if seq >= last or msg.metadata.num_pending == 0:
                    return state
    finally:
        # Stop receiving; the server deletes the ephemeral consumer once it has been inactive
        # for _REPLAY_INACTIVE_THRESHOLD.
        await psub.unsubscribe()


def _replay_drained(consumer: ConsumerInfo, delivered: int) -> bool:
    """Whether the replay consumer has nothing left to deliver and has delivered nothing beyond
    the event with consumer sequence `delivered`, the last one folded (0 before the first). The
    second condition keeps an event that reached the client after its fetch gave up, and so was
    never folded, from passing the replay off as complete."""
    return consumer.num_pending == 0 and consumer.delivered.consumer_seq == delivered


# --- edge behaviour (mirrors the Go StartEdge and TS startEdge) ---
# Edge is the fourth thrall shape in the SDK, alongside the GenServer (start), the FSM (start_fsm) and
# the EventManager (start_event) - but unlike them it is NOT a behaviour: it has no mailbox. An edge owns
# a socket/connection whose input arrives from OUTSIDE the ether (a push - HTTP, a driver), which is
# concurrent and does not fit a serialized mailbox. The user supplies a run-loop (owning the socket) and
# an optional graceful-stop hook instead of call/cast handlers; the rest - connect, heartbeat, ctl-drain
# and fencing - is the same machinery every thrall gets. It is the "model B" edge (you write the code):
# the counterpart to the declarative built-in HTTP ingress (model A, [[edge.http]], lord-side). State
# lives in ordinary thralls behind it, reached via ctx.call / ctx.cast.


@dataclass
class EdgeDef:
    # name: taken from AETHER_NAME when empty.
    name: str = ""
    # init runs once before run, for setup that may fail (open a listener, dial a device).
    init: Optional[Callable[["Ctx"], Any]] = None
    # run is the socket-owning loop. It runs until `stop` is set (a drain from the lord) and must honor
    # it (e.g. `await stop.wait()`). Returning is a clean stop; raising ends the edge ABNORMALLY (the
    # process exits non-zero, so the lord restarts it per its restart policy). Clean up resources opened
    # in init at the end of run - the stop hook is only a drain-time unblocker, not general cleanup.
    run: Optional[Callable[["Ctx", asyncio.Event], Any]] = None
    # stop is an optional hook invoked ONLY on a drain, to unblock run (e.g. server shutdown). It is not
    # called when run returns/raises on its own.
    stop: Optional[Callable[[], Any]] = None
    # version: self-declared build, reported in the heartbeat's self-description. An edge has no
    # operations, so its description carries only the version. Empty = unversioned.
    version: str = ""


def def_edge(name="", init=None, run=None, stop=None, version="") -> EdgeDef:
    """A typed identity/keyword helper mirroring def_thrall / def_fsm / def_event."""
    return EdgeDef(name, init, run, stop, version)


async def start_edge(defn: EdgeDef) -> None:
    """Connect an edge thrall to the ether and run its lifecycle. Mirrors start / start_fsm /
    start_event - reusing the shared connect, heartbeat, ctl-drain and fencing plumbing - but runs the
    user's run-loop in place of a serialized mailbox. Unlike the others (which return once wiring is set
    up and let the process live on its subscriptions), start_edge AWAITS the run-loop: it returns on a
    clean stop and RAISES if the run-loop raised, so the process exits non-zero and the lord restarts it."""
    url = os.environ.get("AETHER_NATS_URL")
    app = os.environ.get("AETHER_APP")
    env_name = os.environ.get("AETHER_NAME", "")
    if not url or not app:
        raise RuntimeError("missing AETHER_NATS_URL / AETHER_APP - a thrall is started via `aether up`")
    name = defn.name or env_name
    if defn.run is None:
        raise RuntimeError(f"edge {name}: run is required")
    ca = os.environ.get("AETHER_NATS_CA")
    nkey_seed = os.environ.get("AETHER_NATS_NKEY_SEED")

    nc = await nats.connect(url, **_connect_kwargs(name, ca, nkey_seed))
    ctx = Ctx(nats=nc, name=name, app=app, log=new_logger(component="thrall", app=app, name=name), singleton_epoch=(_fence_config_from_env() or {}).get("epoch", 0))

    if defn.init is not None:
        await _maybe(defn.init(ctx))

    # stop is set once, by either the ctl drain or a self-terminating run-loop; asyncio.Event is
    # idempotent, so the two racing sources are safe (the Go stop chan + sync.Once analogue).
    stop = asyncio.Event()

    # Run the run-loop as a tracked task; a raise is captured (not left unobserved) and resurfaced below
    # as a non-zero exit, mirroring Go's runErr / TS's runErr.
    run_err: Optional[BaseException] = None

    async def run_wrapper() -> None:
        nonlocal run_err
        try:
            await _maybe(defn.run(ctx, stop))
        except Exception as ex:  # noqa: BLE001
            run_err = ex or RuntimeError("edge run-loop failed")
            ctx.log.error("edge run-loop failed", err=str(ex))

    run_task = asyncio.create_task(run_wrapper())

    # An edge has no mailbox, so it reports zero self-metrics on each heartbeat - the shape the lord's
    # reaper expects (the never-advanced stats snapshot is all zeros).
    stats = _MailboxStats()

    ctl_sub = await nc.subscribe(_sub_ctl(name))

    async def ctl_loop() -> None:
        # Controlled shutdown from the lord. Unlike the other behaviours (which stop their mailbox and
        # terminate), the edge only signals stop and drains gracefully below.
        async for msg in ctl_sub.messages:
            e = _decode(msg.data)
            if e.get("op") in ("drain", "shutdown"):
                stop.set()
                return

    async def heartbeat() -> None:
        interval = _heartbeat_interval()  # lord-configured interval (default 2.0s)
        while not stop.is_set():
            # An edge has no operations, so its self-description carries only the version.
            await _publish_heartbeat(nc, name, stats, lambda: _describe_dict([], [], defn.version))
            try:
                await asyncio.wait_for(stop.wait(), timeout=interval)
            except asyncio.TimeoutError:
                pass

    tasks: list[asyncio.Task] = [asyncio.create_task(c()) for c in (ctl_loop, heartbeat)]

    async def fail(err: BaseException) -> None:
        # Tear down after the run-loop is already running, so an error setting up fencing does not leave
        # the run-loop holding its socket with no way to be told to stop (mirrors Go's fail helper).
        stop.set()
        await run_task
        for t in tasks:
            t.cancel()
        await nc.drain()
        raise err

    try:
        fence_task = await _start_fencing_if_singleton(nc, name, ctx.log, stop)
        if fence_task is not None:
            tasks.append(fence_task)
        lord_fence_task = await _start_lord_liveness_fencing(nc, name, ctx.log, stop)
        if lord_fence_task is not None:
            tasks.append(lord_fence_task)
    except Exception as ex:  # noqa: BLE001
        await fail(ex)

    # Await whichever settles first (Go's select { <-stop / <-runDone }; TS's Promise.race).
    stop_task = asyncio.create_task(stop.wait())
    done, _pending = await asyncio.wait({stop_task, run_task}, return_when=asyncio.FIRST_COMPLETED)

    if run_task in done and stop_task not in done:
        # The run-loop ended on its own: wind down the plumbing and drain. A run-loop error is re-raised
        # so the process exits non-zero (abnormal), letting the lord restart per policy; a clean return
        # is a normal stop.
        stop.set()
        stop_task.cancel()
        for t in tasks:
            t.cancel()
        await nc.drain()
        if run_err is not None:
            raise run_err
        return

    # Drain from the lord (stop set via ctl): run the graceful hook to unblock run, wait for run to
    # finish, then cancel the plumbing and drain.
    if defn.stop is not None:
        await _maybe(defn.stop())
    await run_task
    for t in tasks:
        t.cancel()
    await nc.drain()


def run_edge(defn: EdgeDef) -> None:
    """Convenient entry point: asyncio.run(start_edge(defn))."""
    asyncio.run(start_edge(defn))


# --- SSEStream: live push to the browser (mirrors the Go/TS SSEStream) ---
# The live-push counterpart to the edge: instead of pulling from the ether it pushes the ether OUT to
# browsers over Server-Sent Events. An edge thrall (via start_edge) holds an HTTP server; on a stream
# endpoint the application authorizes the request and derives a subject scope, then hands the connection
# to serve_client, which holds it open and forwards only the events within that scope.
#
# Authorization is deliberately the application's job (verify a token -> subject scope), because auth is
# policy, not mechanism. SSEStream supplies the plumbing: the SSE wire format, a per-connection NATS
# subscription (so NATS never delivers a client an out-of-scope event), backpressure by dropping for a
# slow client, and a drain that ends live connections so the HTTP server can shut down.

# How often an SSE comment (":\n\n") is sent to keep the connection alive through proxies during quiet
# periods; it is ignored by the EventSource client.
_SSE_KEEPALIVE_S = 20.0
# Bounds a single frame write, so a stuck client (one that stops reading) cannot block the writer loop
# forever and thus survive a drain - the analogue of the Go SDK's per-write deadline.
_SSE_WRITE_TIMEOUT_S = 10.0
# Bounds the per-connection queue. A client that cannot keep up drops events (a live view tolerates a
# missed event, not a stalled stream) rather than blocking the NATS callback. Exact parity with the Go
# SDK's fixed 16-event per-connection buffer.
_SSE_CLIENT_BUFFER = 16
# How often the writer loop wakes to check for a client disconnect. aiohttp exposes no disconnect future
# (unlike node's req 'close' event or Go's request context), so the loop polls request.transport at this
# cadence - detection is bounded to one interval instead of waiting for the next keepalive/event write.
_SSE_DISCONNECT_POLL_S = 1.0


class SSEStream:
    """Forwards ether events to browser clients over SSE. One instance is shared by an edge's handlers;
    each serve_client call is one browser connection with its own scoped subscription. aiohttp is
    imported lazily (in serve_client), so the SDK does not require aiohttp for non-SSE thralls."""

    def __init__(self, ctx: "Ctx"):
        self._nc = ctx.nats
        self._closed = asyncio.Event()

    def close(self) -> None:
        """End every live serve_client connection. Call it on drain BEFORE closing the HTTP server, which
        would otherwise wait for the (long-lived) SSE handlers."""
        self._closed.set()

    async def serve_client(self, request, *subjects: str):
        """Hold one browser's SSE connection open, forwarding events from the given subjects until the
        client disconnects or close() is called. Must be called AFTER the application has authorized the
        request and mapped it to subjects - serve_client itself does no authorization. Returns the
        aiohttp response (an early web.Response on a rejected scope, else the drained StreamResponse)."""
        from aiohttp import web  # lazy: only SSE thralls need aiohttp

        if not subjects:
            return web.Response(status=403, text="no subject scope")
        # Defense in depth for a security primitive: the scope must be exact subjects. A wildcard (from an
        # application bug that let a client-controlled segment into the subject) would silently widen it.
        for subj in subjects:
            if "*" in subj or ">" in subj:
                return web.Response(status=400, text="invalid subject scope")

        # A per-connection bounded queue; the subscription callbacks feed it, the writer loop drains it.
        queue: asyncio.Queue = asyncio.Queue(maxsize=_SSE_CLIENT_BUFFER)

        async def on_msg(msg) -> None:
            try:
                queue.put_nowait(msg.data)
            except asyncio.QueueFull:
                pass  # slow client - drop this event for it, keep the connection healthy

        # Per-connection subscriptions, one per exact subject; NATS never delivers anything outside the
        # scope. Subscribe BEFORE preparing the 200, so a subscribe failure is a clean 500 with earlier
        # subs cleaned up (mirrors the Go/TS subscribe-error handling).
        subs: list = []
        try:
            for subj in subjects:
                subs.append(await self._nc.subscribe(subj, cb=on_msg))
        except Exception:  # noqa: BLE001
            for sub in subs:
                await sub.unsubscribe()
            return web.Response(status=500, text="subscribe failed")

        resp = web.StreamResponse(
            headers={
                "Content-Type": "text/event-stream",
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",  # tell nginx & co not to buffer the stream
            }
        )
        await resp.prepare(request)  # sends the headers so the browser's EventSource opens immediately

        async def write_frame(frame: bytes) -> bool:
            # One SSE frame under a per-write timeout, so a stuck client cannot block the loop (and thus
            # survive a drain). Returns False when the connection is gone / the write timed out.
            try:
                await asyncio.wait_for(resp.write(frame), timeout=_SSE_WRITE_TIMEOUT_S)
                return True
            except (ConnectionResetError, ConnectionError, RuntimeError, asyncio.TimeoutError):
                return False

        # The writer loop wakes on a short poll interval so it notices a client disconnect promptly,
        # forwards a data frame the moment one is queued, and emits a keepalive comment only every
        # _SSE_KEEPALIVE_S (last_write tracks either kind of write, so data traffic defers the keepalive).
        closed_task = asyncio.create_task(self._closed.wait())
        last_write = time.monotonic()
        try:
            while True:
                get_task = asyncio.create_task(queue.get())
                done, _pending = await asyncio.wait(
                    {get_task, closed_task}, timeout=_SSE_DISCONNECT_POLL_S, return_when=asyncio.FIRST_COMPLETED
                )
                if closed_task in done:  # the edge is draining
                    get_task.cancel()
                    break
                if get_task in done:
                    # SSE frame: "data: <payload>\n\n". The payload is the raw event JSON from the ether.
                    data = get_task.result()
                    if not await write_frame(b"data: " + data + b"\n\n"):
                        break
                    last_write = time.monotonic()
                    continue
                # Poll tick with nothing queued: drop the client if it disconnected, else keep the
                # connection alive through proxies with a comment once the keepalive interval has elapsed.
                get_task.cancel()
                transport = request.transport
                if transport is None or transport.is_closing():
                    break
                if time.monotonic() - last_write >= _SSE_KEEPALIVE_S:
                    if not await write_frame(b":\n\n"):
                        break
                    last_write = time.monotonic()
        finally:
            closed_task.cancel()
            for sub in subs:
                await sub.unsubscribe()
        return resp


# --- payload contract: opt-in schema validation (mirrors sdk/go/schema and sdk/ts/schema.ts) ---
#
# Validate a payload against a JSON Schema at an application boundary, and decode it into a
# native value in one step. Deliberately outside the transport: the runtime stays untyped,
# the payload stays Any on the wire, and nothing here is wired into call/cast. The application
# calls validate/decode explicitly, at the boundary it owns. See PAYLOAD-CONTRACT.md (AE-042).


@dataclass
class Problem:
    """One schema violation: the JSON Pointer path to the offending value and a message."""

    path: str
    message: str


class ValidationError(Exception):
    """Raised by validate/decode when a payload does not match its schema."""

    def __init__(self, problems: list[Problem]):
        self.problems = problems
        detail = "; ".join(f"{p.path or '(root)'}: {p.message}" for p in problems)
        super().__init__(f"payload does not match schema: {detail}")


_schema_cache: dict[str, Any] = {}


def _require_fastjsonschema():
    try:
        import fastjsonschema
    except ImportError as e:  # opt-in dependency: only importers of the helper need it
        raise ImportError(
            "the aether schema helper needs 'fastjsonschema' (pip install fastjsonschema)"
        ) from e
    return fastjsonschema


def _as_obj(x: Any) -> Any:
    if isinstance(x, (bytes, bytearray)):
        return json.loads(x)
    if isinstance(x, str):
        return json.loads(x)
    return x


def _compiled(schema: Any):
    schema_obj = _as_obj(schema)
    key = json.dumps(schema_obj, sort_keys=True)
    fn = _schema_cache.get(key)
    if fn is None:
        fn = _require_fastjsonschema().compile(schema_obj)
        _schema_cache[key] = fn
    return fn


def validate(schema: Any, payload: Any) -> None:
    """Validate payload against schema; raises ValidationError with the offending path.

    The compiled schema is cached by content, so repeated calls with the same schema do not
    recompile it. `schema` and `payload` may be a dict/list or JSON bytes/str.
    """
    fastjsonschema = _require_fastjsonschema()
    fn = _compiled(schema)
    try:
        fn(_as_obj(payload))
    except fastjsonschema.JsonSchemaValueException as e:
        # e.path is like ["data", "metric"]; the leading root variable is dropped so the
        # pointer matches the Go/TS helpers ("/metric", "" for the document root).
        pointer = "/" + "/".join(str(p) for p in e.path[1:]) if len(e.path) > 1 else ""
        raise ValidationError([Problem(path=pointer, message=e.message)]) from None


def decode(schema: Any, payload: Any) -> Any:
    """Validate payload against schema and return it as a native value (dict/list).

    The ergonomic boundary call: one step yields a trusted value. (A generated dataclass is
    the codegen follow-up; here decode returns the validated JSON value.)
    """
    data = _as_obj(payload)
    validate(schema, data)
    return data
