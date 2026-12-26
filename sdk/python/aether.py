"""aether - the Python SDK for thralls (genservers) in the ether (NATS).

Mirrors the TS and Go SDKs: the same JSON envelope, the same subjects and the same
GenServer semantics. A non-durable thrall reads call/cast/info from a single wildcard
subscription; a durable thrall (AETHER_DURABLE=1) reads call/info over core, but cast
from a durable JetStream consumer with ack (survives a crash). Received calls and casts
go through a bounded mailbox, and state is protected by a single asyncio lock = a
serialized mailbox.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import copy
import json
import logging
import os
import re
import secrets
import ssl
import sys
import time
import traceback
import weakref
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Optional

import nats
from nats.aio.subscription import DEFAULT_SUB_PENDING_MSGS_LIMIT
from nats.errors import (
    ConnectionClosedError, MaxPayloadError, NoRespondersError, SlowConsumerError, TimeoutError as NatsTimeoutError,
)
from nats.js.errors import BucketNotFoundError, KeyNotFoundError, NotFoundError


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


async def _publish_heartbeat(nc, name, mailbox, describe=None) -> None:
    """Publish one liveness beat carrying the metrics of the thrall's mailbox (anything with a
    snapshot) and, when a describe is supplied, its self-description. Shared by the periodic loop
    and the crash-path dying breath."""
    payload = mailbox.snapshot()
    if describe is not None:
        payload["describe"] = describe()
    hb = {"v": 1, "kind": "hb", "to": name, "payload": payload, "ts": int(time.time() * 1000)}
    await nc.publish(_sub_hb(name), _encode(hb))


# --- singleton fencing (mirrors the Go/TS SDKs) ---
# Lease/interval mirror internal/singleton.TTL (3s): the interval is the verification cadence,
# the lease the grace after which an unverifiable lock is presumed lost.
_FENCE_LEASE_MS = 3000
_FENCE_INTERVAL_MS = 1000
# The bound on one read of the lord's lease, mirrors internal/lordlease. It makes up for the second read
# (see _fencing): without it an orphan on a dead bus would wait out the client's timeout (5 s) twice.
_LORD_FENCE_READ_TIMEOUT_MS = 2000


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
    recheck: bool = False,
    read_timeout_ms: Optional[int] = None,
) -> None:
    """Run a self-fencing loop independent of the lord: on each tick verify the epoch in the KV.
    On a confirmed loss (epoch superseded or key gone) it calls on_lost at once; when the KV
    cannot be reached it calls on_lost once the lease elapses without a confirmation, bounding
    the window in which the fenced condition may already have failed. on_lost is expected to
    terminate the process. label prefixes the log lines.

    recheck asks for a second read in a row before a missing key, or a failed read past the lease,
    counts as a loss. It suits the lord's lease, which a living lord renews under the same epoch even
    after it expired: when the whole machine stops for longer than the TTL, the key expires on wake-up
    before the lord renews it, and a read under way at the time runs into its timeout. A lock never
    comes back that way (its holder renews by CAS), so a singleton gives up on the first missing key.
    read_timeout_ms bounds one read; without it the client's own timeout applies."""
    interval = interval_ms / 1000.0
    lease = lease_ms / 1000.0
    read_timeout = None if read_timeout_ms is None else read_timeout_ms / 1000.0
    last_confirmed = time.monotonic()
    # What the reads since last_confirmed said: any of them failed to confirm, and any found no key.
    doubted = missing = False
    while not stop.is_set():
        try:
            entry = await asyncio.wait_for(kv.get(cfg["key"]), read_timeout)
            rec = json.loads(bytes(entry.value))
            if rec.get("epoch") != cfg["epoch"]:
                on_lost(f"{label} lost (epoch superseded)")
                return
            last_confirmed = time.monotonic()
            doubted = missing = False
        except KeyNotFoundError:
            if missing or not recheck:
                on_lost(f"{label} lost (key gone)")
                return
            log.warn(f"{label}: key gone, checking once more")
            doubted = missing = True
        except Exception as ex:  # noqa: BLE001  - cannot reach the KV: fail safe after the lease
            err = str(ex) or type(ex).__name__  # the timeout of wait_for carries no message
            if time.monotonic() - last_confirmed > lease and (doubted or not recheck):
                on_lost(f"{label} unverifiable for over {lease_ms}ms: {err}")
                return
            log.warn(f"{label}: verify failed, will retry", err=err)
            doubted = True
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
    kv = await _jetstream(nc).key_value(cfg["bucket"])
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
    kv = await _jetstream(nc).key_value(cfg["bucket"])
    return asyncio.create_task(_fencing("lord-liveness fencing", kv, cfg, log, stop,
                                        _exit_on_lost("lord-liveness fencing", name, log),
                                        recheck=True, read_timeout_ms=_LORD_FENCE_READ_TIMEOUT_MS))


def _exit_on_lost(label: str, name: str, log: Any) -> Callable[[str], None]:
    """Production on_lost: log the loss and hard-exit. Tests inject their own on_lost so the
    shared fencing loop stays verifiable without exiting."""
    def on_lost(reason: str) -> None:
        log.error(f"{label}: self-terminating", name=name, reason=reason)
        os._exit(1)

    return on_lost


def _connect_kwargs(
    name: str, ca: Optional[str] = None, nkey_seed: Optional[str] = None,
    error_cb: Optional[Callable[[Exception], Any]] = None, own: Optional["_OwnIdentity"] = None,
    account: str = "bus",
) -> dict:
    """Build the kwargs for nats.connect: the thrall name plus, when the bus is
    secured, a TLS context (server verification) and the nkey seed path. Absent
    fields leave the connection unsecured, exactly as before. error_cb, when given,
    receives the connection's asynchronous errors (see _nats_error_cb). A thrall with an
    identity signs in with the key the lord gave it for the account and receives every reply
    in inboxes of its own."""
    kwargs: dict[str, Any] = {"name": name}
    if ca:
        kwargs["tls"] = ssl.create_default_context(cafile=ca)
    if own is not None:
        kwargs.update(own.connect_kwargs(account))
    elif nkey_seed:
        kwargs["nkeys_seed"] = nkey_seed
    if error_cb is not None:
        kwargs["error_cb"] = error_cb
    return kwargs
from nats.js.api import AckPolicy, ConsumerConfig, ConsumerInfo, DeliverPolicy, KeyValueConfig, StorageType


class _Connection(nats.NATS):
    """The nats-py client, except that a message it cannot read does not end it. The library reads the
    headers, the subject and the reply of a message inside its reading loop, where an exception stops the
    loop: the thrall would hear nothing more, its heartbeat going on all the same. Anyone who may send the
    thrall a message could do that to it, and one stored in a durable mailbox would do it again after
    every restart.

    What is wrong is left out instead and the message goes on, as in Go: whoever reads the mailbox then
    drops it, and acknowledges it if it was stored."""

    links: Optional["_Links"] = None  # the connections of the thrall this one belongs to

    async def _process_msg(self, sid: int, subject: bytes, reply: bytes, data: bytes, headers: bytes) -> None:
        await super()._process_msg(sid, _as_utf8(subject), _as_utf8(reply), data, headers)

    async def _process_headers(self, headers: Any) -> Optional[dict]:
        try:
            return await super()._process_headers(headers)
        except (IndexError, ValueError) as ex:
            await self._error_cb(ex)
            return None

    def _build_message(self, sid: int, subject: bytes, reply: bytes, data: bytes, headers: Optional[dict]) -> Any:
        # A status is how the server says that a fetch found nothing. On a message out of a stream it is
        # what the sender put there, and a fetch of the library's (the SDK has its own, _Puller) would
        # take it for a status and never hand that message over.
        if headers and reply.startswith(b"$JS.ACK."):
            headers.pop("Status", None)
        return super()._build_message(sid, subject, reply, data, headers)


def _as_utf8(token: bytes) -> bytes:
    return token if not token or token.isascii() else token.decode("utf-8", "replace").encode()


@dataclass(eq=False)
class _Links:
    """The connections of a thrall. Without identities all of them are one. With identities the calls, the
    streams of the runtime and the JetStream of the app are in accounts of their own, and a connection
    belongs to one account."""

    bus: Any  # calls, casts, heartbeats
    storage: Any  # the thrall's mailbox and event log, to read from; None when it may read neither
    app: Any  # what ctx.nats is: the JetStream of the app with the kv grant, else the bus
    ending: bool = False  # set once the thrall itself closes them

    async def drain(self) -> None:
        """End the connections after a drain of the thrall. The bus goes last: the replies of the handlers
        that were just waited for leave over it, also when one of the others is gone already."""
        self.ending = True
        for nc in (self.storage, self.app):
            if nc is not None and nc is not self.bus and not nc.is_closed:
                await nc.drain()
        await self.bus.drain()


def _links_of(nc: Any) -> _Links:
    """The connections of the thrall that nc belongs to. A connection somebody opened themselves stands for
    all of them."""
    return getattr(nc, "links", None) or _Links(bus=nc, storage=nc, app=nc)


class NoStorageError(Exception):
    """The thrall is to read a stream of its own and has no key to do it with."""

    def __init__(self) -> None:
        super().__init__("the thrall has no connection to its streams")


def _exit_on_lost_connection(name: str) -> Callable[[str, Any], None]:
    def lost(account: str, reason: Any) -> None:
        new_logger(component="thrall", app=os.environ.get("AETHER_APP", ""), name=name).error(
            "connection closed for good - self-terminating for restart", account=account, reason=str(reason))
        os._exit(1)

    return lost


async def _connect(url: str, name: str, error_cb: Optional[Callable[[Exception], Any]] = None,
                   lost: Optional[Callable[[str, Any], None]] = None) -> _Links:
    """Connect the thrall that calls itself name, the way the lord's environment says.

    lost is told that a connection other than the bus is closed for good though the thrall is not ending;
    it ends the process unless a test says otherwise. The bus says so by itself: the heartbeats stop and the
    lord restarts the thrall. Without its streams or the JetStream of the app the thrall would look healthy
    and do nothing."""
    lost = lost or _exit_on_lost_connection(name)
    own = _take_identity()
    if own is not None and own.name != name:
        raise RuntimeError(f'the thrall calls itself "{name}" but the lord gave it the identity of "{own.name}"')
    opened: list[_Connection] = []

    async def to(account: str) -> _Connection:
        nc = _Connection()

        async def closed() -> None:
            # links are missing while the connections are being opened, which fails by itself.
            if nc.links is not None and not nc.links.ending:
                lost(account, nc.last_error or "closed by the thrall")

        kwargs = _connect_kwargs(
            name, os.environ.get("AETHER_NATS_CA"), os.environ.get("AETHER_NATS_NKEY_SEED"), error_cb, own, account)
        if account != "bus":
            kwargs["closed_cb"] = closed
        await nc.connect(url, **kwargs)
        opened.append(nc)
        if own is not None:
            _owners[nc] = own
        return nc

    try:
        bus = await to("bus")
        if own is None:
            return _links_of(bus)
        links = _Links(
            bus=bus,
            storage=await to("storage") if own.may_connect_to("storage") else None,
            app=await to("kv") if own.may_connect_to("kv") else bus,
        )
    except BaseException:
        for nc in opened:
            await nc.close()
        raise
    for nc in opened:
        nc.links = links
    return links


# The JetStream API of the runtime's state as a thrall with an identity sees it: the state is in an account
# of its own. Mirrors wire.StateAPI.
_STATE_API = "$JS.state.API"


def _api_prefix(nc: Any) -> str:
    """Where the JetStream API that holds the runtime's state listens on nc."""
    return _STATE_API if nc in _owners else "$JS.API"


def _jetstream(nc: Any, timeout: float = 5) -> Any:
    """The JetStream that holds the runtime's state. The one of the app is ctx.nats.jetstream()."""
    return nc.jetstream(prefix=_api_prefix(nc), timeout=timeout)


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


def _stop_order(data: bytes) -> Optional[str]:
    """The order to end ("drain" or "shutdown") that a message on the thrall's control subject carries.
    Anybody can have an answer of the NATS server delivered there, so what is not an envelope is no order."""
    try:
        e = _decode(data)
    except (ValueError, RecursionError):
        return None
    op = e.get("op") if isinstance(e, dict) else None
    return op if op in ("drain", "shutdown") else None


# --- identities (mirrors sdk/go/thrall/identity.go, internal/identity and the TS identity.ts) ---
#
# With [identity] in the manifest every thrall has a key of its own and may send only what the manifest
# lets it. A call or cast then carries its caller and its operation in the subject:
#
#   aether.<app>.<target>.call.<caller>.<op>
#
# The server checks the subject against the key of whoever publishes it, so the receiver reads the
# caller from something the caller could not choose. The addressing is pinned by testdata/wire/identity.
# With identities off nothing here changes what the SDK does.

# The thrall's own nkey seeds: the seeds themselves, not paths. A connection belongs to one NATS account, so
# there is a key for each: the bus always, the other two only when the manifest gives the thrall a reason.
_ENV_NKEY = "AETHER_NATS_NKEY"
_ENV_NKEY_STORAGE = "AETHER_NATS_NKEY_STORAGE"  # the thrall's mailbox and event log, to read
_ENV_NKEY_KV = "AETHER_NATS_NKEY_KV"  # the JetStream of the app (the kv grant)
_NKEY_OF_ACCOUNT = {"bus": _ENV_NKEY, "storage": _ENV_NKEY_STORAGE, "kv": _ENV_NKEY_KV}
_ENV_RIGHTS = "AETHER_RIGHTS"  # what the manifest lets the thrall do, as JSON
_OPERATOR = "_operator"  # the caller of the operator CLI; no thrall can have this name
_INBOX = "_INBOX.id."
_TOKEN = re.compile(r"[A-Za-z0-9_-]+")


@dataclass(frozen=True)
class Identity:
    """Who sent a message, as the bus enforced it: the sender had no say in it."""

    # The sending thrall's name in the manifest, or the name a runtime child was started under; empty
    # for an unknown sender and for the operator.
    name: str = ""
    # Set for a message from the operator CLI.
    operator: bool = False

    @property
    def known(self) -> bool:
        """Whether the bus vouches for the sender."""
        return self.operator or self.name != ""

    def is_(self, name: str) -> bool:
        """Whether the sender is the thrall `name`. False for an unknown sender and for the operator, so
        a check written with it refuses everyone while identities are off."""
        return name != "" and self.name == name

    def __str__(self) -> str:
        """The sender for a log or an audit record. No thrall can have the operator's name, so the two
        are never mixed up."""
        return _OPERATOR if self.operator else self.name or "unknown"


# The sender of every message while identities are off, and of what nobody sent.
UNKNOWN_CALLER = Identity()


def _identity_of(caller: str) -> Identity:
    return Identity(operator=True) if caller == _OPERATOR else Identity(caller)


def _scope_key(caller: Identity, key: str) -> str:
    """Make an idempotency key the caller's own: two callers that use the same key are two operations,
    and the cached reply to one must not reach the other."""
    return f"{caller}/{key}" if key and caller.known else key  # no name contains a slash


def _op_token(op: str) -> str:
    """Write an operation's name as one subject token. Letters, digits, "_" and "-" stay as they are;
    every other byte becomes "=" and two hex digits, so distinct names stay distinct and none can add a
    token or a wildcard. The empty name is a lone "="."""
    if op == "":
        return "="
    if _TOKEN.fullmatch(op):
        return op
    # Half of a surrogate pair, which JSON can carry and UTF-8 cannot, counts as U+FFFD, as it does in
    # Go and TS.
    whole = op.encode("utf-16-le", "surrogatepass").decode("utf-16-le", "replace")
    return "".join(chr(b) if _TOKEN.fullmatch(chr(b)) else f"={b:02X}" for b in whole.encode())


def _call_from(app: str, target: str, caller: str, op: str) -> str:
    return f"{_sub_call(app, target)}.{caller}.{_op_token(op)}"


def _cast_from(app: str, target: str, caller: str, op: str) -> str:
    return f"{_sub_cast(app, target)}.{caller}.{_op_token(op)}"


def _from_anyone(subject: str) -> str:
    """The subject an identified thrall receives on in place of subject (_sub_call, _sub_cast or
    _sub_data): whoever sends whichever operation."""
    return f"{subject}.*.*"


def _lord_ctl_from(caller: str) -> str:
    return f"{_sub_lord_ctl()}.{caller}"


def _identity_inbox(caller: str) -> str:
    """The prefix of the inboxes an identity receives its replies on. Each has its own, because a shared
    one would let every thrall read the replies to all the others."""
    return f"{_INBOX}{caller}"


def _is_inbox_of(caller: str, subject: str) -> bool:
    """Whether subject is a concrete inbox of the identity caller."""
    prefix = f"{_identity_inbox(caller)}."
    return caller != "" and subject.startswith(prefix) and len(subject) > len(prefix)


@dataclass(frozen=True)
class _Addressed:
    """What the subject of an identified message says about it."""

    verb: str  # "call" or "cast"
    caller: str  # who sent it, as the server let it through
    op: str  # the operation, as _op_token writes it


def _parse_from(subject: str) -> Optional[_Addressed]:
    """Read the subject of an identified call or cast; None for any other subject."""
    tokens = subject.split(".")
    if len(tokens) != 6 or tokens[0] != "aether" or tokens[3] not in ("call", "cast"):
        return None
    return _Addressed(*tokens[3:])


class NotAllowedError(Exception):
    """Raised at once for what the manifest does not allow this thrall: a call or cast outside its calls
    list, start_child and stop_child without the spawn grant, rebuild of a log that is not declared
    event_log_use = "rebuild". It exists only with identities on."""

    def __init__(self, what: str) -> None:
        super().__init__(f"{what}: not allowed by the manifest")


@dataclass(frozen=True)
class _Rule:
    """One entry of a calls list: a target ("*" for every thrall of the app) and optionally a single
    operation of it (empty = every one)."""

    target: str
    op: str


def _parse_rule(entry: str) -> _Rule:
    """Read an entry of a calls list: "memory", "registry:describe" or "*"."""
    target, colon, op = entry.partition(":")
    if target != "*" and not _TOKEN.fullmatch(target):
        raise ValueError(f"calls: {entry!r} does not name a thrall")
    if colon and not op:
        raise ValueError(f"calls: {entry!r} names no operation after the colon")
    return _Rule(target, op)


def _covered(rules: list[_Rule], target: str, op: str) -> bool:
    """Whether one of the rules allows op of target."""
    return any(r.target in ("*", target) and r.op in ("", op) for r in rules)


class _OwnIdentity:
    """Who the lord made this process, and what it may do. The SDK knows the rights only to refuse the
    rest at once: the server drops a message that is not allowed without a word, and the sender would
    wait for its timeout. It is the server that enforces them."""

    def __init__(self, app: str, name: str, seeds: dict[str, str], rights: dict) -> None:
        self.app = app
        self.name = name
        self._seeds = seeds  # by account, only those it has
        self._calls = [_parse_rule(entry) for entry in rights.get("calls") or []]
        self._may_spawn = rights.get("spawn") is True
        self._may_replay = rights.get("replay") is True
        self.replies = _Replies(name)  # to what it asks on the bus

    def may_connect_to(self, account: str) -> bool:
        return account in self._seeds

    def connect_kwargs(self, account: str) -> dict:
        try:
            import nkeys  # noqa: F401  (nats-py signs with it, and reports its absence less clearly)
        except ImportError as ex:
            raise RuntimeError("a thrall with an identity needs the nkeys package: pip install 'nats-py[nkeys]'") from ex
        # The names nats-py gives to inboxes can be computed from one another, and any thrall may publish
        # into them, so a part they all share is secret.
        inbox = f"{_identity_inbox(self.name)}.{secrets.token_hex(16)}"
        kwargs = {"nkeys_seed_str": self._seeds[account], "inbox_prefix": inbox}
        if account == "bus":
            kwargs["closed_cb"] = self.replies.closed
        return kwargs

    def check_call(self, what: str, app: str, target: str, op: str) -> None:
        if app != self.app or not _covered(self._calls, target, op):
            raise NotAllowedError(f"{what} {target}/{op}")

    def check_spawn(self) -> None:
        if not self._may_spawn:
            raise NotAllowedError("starting and stopping children needs the spawn grant")

    def check_replay(self) -> None:
        if not self._may_replay:
            raise NotAllowedError('replaying the event log needs event_log_use = "rebuild"')


def _take_identity() -> Optional[_OwnIdentity]:
    """The identity the lord gave this process, None when it gave none. It takes the keys out of the
    environment, so programs the thrall starts do not inherit them."""
    found = {account: os.environ.pop(env, "") for account, env in _NKEY_OF_ACCOUNT.items()}
    seeds = {account: seed for account, seed in found.items() if seed}
    if "bus" not in seeds:
        return None
    try:
        rights = json.loads(os.environ.get(_ENV_RIGHTS, ""))
        return _OwnIdentity(os.environ.get("AETHER_APP", ""), os.environ.get("AETHER_NAME", ""), seeds, rights)
    except (ValueError, AttributeError) as ex:
        raise RuntimeError(f"identity: {_ENV_RIGHTS}: {ex}") from ex


# The connections this process opened with its identity. Any other one sends and receives as if
# identities were off: it has no name on the bus that the SDK could use.
_owners: weakref.WeakKeyDictionary[Any, _OwnIdentity] = weakref.WeakKeyDictionary()


def _call_subject(nc: Any, app: str, target: str, op: str) -> str:
    """The subject a call of op goes out on over nc. Raises NotAllowedError when the manifest does not
    allow the call."""
    own = _owners.get(nc)
    if own is None:
        return _sub_call(app, target)
    own.check_call("call", app, target, op)
    return _call_from(app, target, own.name, op)


def _cast_subject(nc: Any, app: str, target: str, op: str) -> str:
    """_call_subject for a cast."""
    own = _owners.get(nc)
    if own is None:
        return _sub_cast(app, target)
    own.check_call("cast", app, target, op)
    return _cast_from(app, target, own.name, op)


def _lord_ctl_subject(nc: Any) -> str:
    """Where this process asks the lord to start or stop a child."""
    own = _owners.get(nc)
    if own is None:
        return _sub_lord_ctl()
    own.check_spawn()
    return _lord_ctl_from(own.name)


def _receive_subject(nc: Any, subject: str) -> str:
    """The subject a thrall receives on, given the one it receives on without an identity."""
    return _from_anyone(subject) if nc in _owners else subject


_NO_RESPONDERS = "503"  # the status the server answers with when nobody is subscribed to the subject


async def _request(nc: Any, subject: str, data: bytes, timeout: float) -> Any:
    """Send a request over nc and wait for the reply, as nc.request does. Every thrall may publish into
    every inbox, since anybody may have called it, so what keeps a thrall from answering a question put
    to another one is that it cannot know where the answer is expected. nc.request does not give that: it
    tells the replies of a connection apart by tokens from a generator that is not made to be
    unpredictable. With an identity the name under which a reply is expected is therefore a secret of its
    own for each request."""
    own = _owners.get(nc)
    if own is None:
        return await nc.request(subject, data, timeout=timeout)
    msg = await own.replies.ask(nc, subject, data, timeout)
    if not msg.data and msg.headers and msg.headers.get("Status") == _NO_RESPONDERS:
        raise NoRespondersError
    return msg


class _Replies:
    """Hands the replies that arrive on one connection to the requests waiting for them. They share a
    subscription, because one for each request would make every call slower."""

    def __init__(self, caller: str) -> None:
        self._inbox = f"{_identity_inbox(caller)}.{secrets.token_hex(16)}."
        self._waiting: dict[str, asyncio.Future] = {}  # by secret
        self._subscribing: Optional[asyncio.Task] = None

    async def ask(self, nc: Any, subject: str, data: bytes, timeout: float) -> Any:
        if self._subscribing is None:
            self._subscribing = asyncio.create_task(nc.subscribe(f"{self._inbox}*", cb=self._receive))
        await asyncio.shield(self._subscribing)  # by whoever asks first; the others must not go out before it
        secret = secrets.token_hex(16)
        reply = asyncio.get_running_loop().create_future()
        self._waiting[secret] = reply
        try:
            await nc.publish(subject, data, reply=self._inbox + secret)
            return await asyncio.wait_for(reply, timeout)
        except asyncio.TimeoutError as ex:
            raise NatsTimeoutError from ex
        finally:
            del self._waiting[secret]

    async def _receive(self, msg: Any) -> None:
        """Pass a reply on. Only the first one to a request counts; one that nobody waits for any more is
        dropped."""
        reply = self._waiting.get(msg.subject[len(self._inbox):])
        if reply is not None and not reply.done():
            reply.set_result(msg)

    async def closed(self) -> None:
        """The connection is closed: nobody will be answered any more."""
        for reply in self._waiting.values():
            if not reply.done():
                reply.set_exception(ConnectionClosedError())


class _ForeignMessage(ValueError):
    """A message that does not stand by its subject."""


_STRING_FIELDS = ("id", "trace", "idem", "kind", "from", "to", "op", "status")
_INTEGER_FIELDS = ("v", "ts", "deadline")


def _no_constant(name: str) -> None:
    raise ValueError(f"{name} is no JSON")


def _decode_strictly(data: bytes) -> dict:
    """An envelope as Go reads it: UTF-8 without a byte order mark, no NaN, and the fields of the types
    Go decodes them as, those that are null left out. A handler gets the trace and the id as they came and
    passes the trace and the payload on, so what is wrong would not end here: the next thrall would
    refuse the whole message."""
    e = json.loads(data.decode("utf-8", "replace"), parse_constant=_no_constant)
    if not isinstance(e, dict):
        raise ValueError("not an object")
    for field in (*_STRING_FIELDS, *_INTEGER_FIELDS, "error"):
        if field in e and e[field] is None:
            del e[field]
    for field in _STRING_FIELDS:
        if not isinstance(e.get(field, ""), str):
            raise ValueError(f"{field} is not a string")
    for field in _INTEGER_FIELDS:
        value = e.get(field, 0)
        if not isinstance(value, int) or isinstance(value, bool) or not -2 ** 63 <= value < 2 ** 63:
            raise ValueError(f"{field} is not an integer")
    error = e.get("error", {})
    if not isinstance(error, dict) \
            or not all(isinstance(error.get(field), (str, type(None))) for field in ("type", "code", "message")) \
            or not isinstance(error.get("retryable"), (bool, type(None))):
        raise ValueError("error is not an error")
    return e


def _open_message(identified: bool, subject: str, data: bytes) -> tuple[dict, Identity]:
    """Read the envelope of a message that came on subject, and who sent it. Raises ValueError for a
    message no handler may see: one that is not an envelope, and with identities on one that does not
    stand by its subject. The subject is what the server checked, so the kind and the operation of the
    envelope must be the ones it names; otherwise a thrall allowed one operation could run another
    through it, and an answer of the server's that someone had delivered here could pass for a message of
    theirs."""
    try:
        e = _decode_strictly(data) if identified else _decode(data)
    except RecursionError as ex:  # nested too deep to be read; not a ValueError, but no envelope either
        raise ValueError("nested too deep") from ex
    if not isinstance(e, dict):
        raise ValueError("not an object")
    if not identified:
        return e, UNKNOWN_CALLER
    sent = _parse_from(subject)
    if sent is None or e.get("kind") != sent.verb or _op_token(e.get("op", "")) != sent.op:
        raise _ForeignMessage("the envelope is not what its subject says")
    return e, _identity_of(sent.caller)


def _may_answer(msg: Any) -> bool:
    """Whether a message's reply goes to an inbox of whoever sent it. The server checks only that this
    thrall may publish where it answers, so without this a caller could have the answer sent on as a call
    of this thrall's, or to somebody who waits for another answer."""
    if not msg.reply:
        return True
    sent = _parse_from(msg.subject)
    return sent is not None and _is_inbox_of(sent.caller, msg.reply)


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


def _call_deadline(e: dict) -> Optional[float]:
    """The instant (Unix ms) the caller of a call stops waiting, as a handler's Ctx carries it: the
    envelope's deadline, or None for a call without one (an older caller). Any positive number is
    taken, as the TS and Go SDKs take it: an older TS caller could stamp a fractional deadline."""
    deadline = e.get("deadline")
    if isinstance(deadline, bool) or not isinstance(deadline, (int, float)):
        return None
    return deadline if deadline > 0 else None


# Waiting for the target of a call to come up (Client.call(wait_for_target=...)). A lord starts its
# thralls concurrently, so a thrall that calls another right after it starts may find nobody
# subscribed yet: the call fails at once with NoRespondersError. The wait turns that into a bounded
# retry. It is safe because it retries exactly that error, which means nobody received the message
# - so nothing ever runs twice. The pause between attempts starts short, so a target that is a
# moment from subscribing is reached quickly, and doubles up to a ceiling, so a target that takes
# longer is not hammered. Mirrors the Go SDK's WithWaitForTarget.
_WAIT_FIRST_PAUSE = 0.1
_WAIT_MAX_PAUSE = 1.0


async def _call_waiting_for_target(target: str, wait: float, not_after_ms: Optional[float],
                                   notify: Optional[Callable[[str, float], Any]],
                                   attempt: Callable[[], Awaitable[Any]]) -> Any:
    """Run attempt until it does not fail for want of a target, or until the wait is over. The wait
    ends `wait` seconds from now, and the last attempt is made at that instant. From a handler it may
    end earlier, at the deadline of the message being handled (not_after_ms); no attempt is made at
    that instant, since the caller of the handler has given up by then, so the call gives up as soon
    as the next attempt would not start before it. The last NoRespondersError is raised unchanged,
    as a call without the wait would have raised it. notify is awaited before each pause (it may be
    a coroutine function); what it raises ends the call."""
    start = time.monotonic()
    until = start + wait
    attempt_at_end = True
    if not_after_ms is not None:
        handler_until = start + (not_after_ms / 1000 - time.time())
        if handler_until < until:
            until, attempt_at_end = handler_until, False
    pause = _WAIT_FIRST_PAUSE
    final = False
    while True:
        try:
            return await attempt()
        except NoRespondersError:
            if final:
                raise
            left = until - time.monotonic()
            if left <= 0:
                raise
            if left <= pause:
                if not attempt_at_end:
                    raise  # the next attempt would not start before the handler's caller gives up
                final = True  # the pause ends with the wait, and so does the attempt after it
            if notify is not None:
                await _maybe(notify(target, time.monotonic() - start))
            await asyncio.sleep(min(pause, left))
            pause = min(2 * pause, _WAIT_MAX_PAUSE)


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


_INT64_MAX = 2 ** 63 - 1


def _positive_int_env(key: str, default: int) -> int:
    """The value of the environment variable key when it is a positive integer written as plain
    ASCII decimal digits (no sign, no spaces) that fits an int64, else default - so a typo never
    turns a limit off or into zero. Every SDK reads these variables by the same rule."""
    raw = os.environ.get(key, "")
    if re.fullmatch(r"[0-9]+", raw) and 0 < int(raw) <= _INT64_MAX:
        return int(raw)
    return default


@dataclass(frozen=True)
class _MailboxLimits:
    """How much a thrall's mailbox holds: at most max messages and, past the first one, at most
    max_bytes bytes of them."""

    max: int = DEFAULT_MAILBOX_MAX
    max_bytes: int = DEFAULT_MAILBOX_MAX_BYTES

    @staticmethod
    def from_env() -> "_MailboxLimits":
        """The limits the lord injected (AETHER_MAILBOX_MAX / AETHER_MAILBOX_MAX_BYTES), each
        falling back to its default. Read once, when the thrall starts."""
        return _MailboxLimits(_positive_int_env(_ENV_MAILBOX_MAX, DEFAULT_MAILBOX_MAX),
                              _positive_int_env(_ENV_MAILBOX_MAX_BYTES, DEFAULT_MAILBOX_MAX_BYTES))


class _Letter:
    """One message the mailbox holds, as it accounts for it: its size in bytes and the moment it
    was admitted, which is where its latency starts. Once the message has been read, also who sent it."""

    __slots__ = ("size", "received", "caller")

    def __init__(self, size: int) -> None:
        self.size = size
        self.received = time.perf_counter()
        self.caller = UNKNOWN_CALLER


class _Mailbox:
    """A thrall's bounded mailbox: it decides which received messages are taken in, accounts for
    each one until it is finished, and reports both on every heartbeat. Shared by the GenServer,
    its concurrent web pool, the FSM and the event manager (mirrors the Go and TS SDKs).

    admit takes a message in while it fits: the mailbox is empty, or it holds fewer than max
    messages and the message keeps the total within max_bytes. A message that does not fit is the
    caller's to turn away - a call with refuse_call (answered "overloaded"), a cast with drop_cast.
    enter takes a message in without asking, for what the bound does not apply to: a state
    timeout, and a durable cast, which its consumer fetched only because there was room for it.

    An admitted message ends exactly once: finish when its handler ran (after started), release
    when it left without running (dropped past its deadline, refused, cancelled while it waited),
    give_up when it was a durable cast given up as poison. So depth - running is what is still
    waiting.

    A stretch of refusals is an overload episode, logged once when it begins and once when the
    mailbox has drained to half of both its limits, with what the episode turned away. The
    subscriptions the mailbox is fed from are watched: their own pending messages count towards the
    reported depth, and the messages the NATS library discarded at its pending limit are counted
    apart."""

    def __init__(self, limits: _MailboxLimits, log: Any) -> None:
        self.limits = limits
        self._log = log
        self.depth = 0  # messages admitted and not yet finished
        self.bytes = 0  # their total size
        self.running = 0  # handlers executing right now
        self.processed = 0
        self.expired_total = 0  # calls dropped unexecuted past their deadline
        self.panics = 0  # handler crashes contained by a web thrall
        self.last_ms = 0.0  # how long the most recent handler took, from admission
        self.overloaded = 0  # calls refused because the mailbox was full
        self.dropped = 0  # casts dropped because the mailbox was full
        self.nats_dropped = 0  # messages the NATS library discarded at its pending limit
        self.poisoned = 0  # durable casts given up as poison
        self._episode: Optional[_OverloadEpisode] = None
        self._feeds: list = []  # the library subscriptions the mailbox is fed from
        self._closed = False
        self._closing = asyncio.Event()  # set once the mailbox is closed
        self._released: list[asyncio.Future] = []  # resolved at the next release, or when the mailbox closes

    # --- admission ---

    def admit(self, size: int) -> Optional[_Letter]:
        """Take in a message of size bytes if it fits, else None (and nothing changes)."""
        if self.depth > 0 and (self.depth >= self.limits.max or self.bytes + size > self.limits.max_bytes):
            return None
        return self.enter(size)

    def enter(self, size: int = 0) -> _Letter:
        """Take in a message without the admission check."""
        self.depth += 1
        self.bytes += size
        return _Letter(size)

    def refuse_call(self) -> None:
        """Count a call that did not fit (the caller is answered "overloaded")."""
        self.overloaded += 1
        self._overflowed().refused += 1

    def drop_cast(self) -> None:
        """Count a cast that did not fit and was dropped."""
        self.dropped += 1
        self._overflowed().dropped += 1

    def _overflowed(self) -> "_OverloadEpisode":
        if self._episode is None:
            self._episode = _OverloadEpisode()
            self._log.warn(f"mailbox full ({self.depth} messages, {self.bytes} bytes; limit {self.limits.max} "
                           f"messages, {self.limits.max_bytes} bytes): refusing calls and dropping casts")
        return self._episode

    # --- the life of an admitted message ---

    def started(self) -> None:
        """The message's turn has come: it stops waiting and its handler runs. Paired with finish."""
        self.running += 1

    def finish(self, letter: _Letter) -> None:
        """The message's handler has returned (or raised)."""
        self.last_ms = (time.perf_counter() - letter.received) * 1000.0
        self.processed += 1
        self.running -= 1
        self.release(letter)

    def release(self, letter: _Letter) -> None:
        """The message leaves the mailbox. On its own: it left without its handler running.

        An overload episode ends once the mailbox is down to half of both its limits - not at the
        first free place, so a mailbox hovering at a limit logs one episode rather than one per
        message, whichever limit it hovers at."""
        self.depth -= 1
        self.bytes -= letter.size
        if (self._episode is not None and self.depth <= self.limits.max // 2
                and self.bytes <= self.limits.max_bytes // 2):
            episode, self._episode = self._episode, None
            self._log.info(f"mailbox recovered: refused {episode.refused} calls and dropped "
                           f"{episode.dropped} casts while full")
        self._wake_released()

    def give_up(self, letter: _Letter) -> None:
        """A durable cast is given up as poison: it leaves the mailbox without its handler running,
        and is counted."""
        self.poisoned += 1
        self.release(letter)

    def expired(self) -> None:
        """Count a call dropped unexecuted past its deadline (the message itself still ends with
        release)."""
        self.expired_total += 1

    def panicked(self) -> None:
        """Count a handler crash the thrall contained (the message itself still ends with finish)."""
        self.panics += 1

    # --- room, for a consumer that fetches only what fits ---

    @property
    def room(self) -> int:
        """How many more messages the mailbox admits before it is full by count."""
        return max(0, self.limits.max - self.depth)

    def vacancy(self, want: int, largest: int) -> tuple[int, Optional[asyncio.Future]]:
        """How many messages a reader that takes them in batches - the durable consumer - may take
        into the mailbox now, at most want. Every SDK sizes a durable batch by this same rule:
          - no more than the places left under the message limit;
          - once the reader knows how large its messages run (largest, the largest of its previous
            batch; 0 while unknown), no more than fit into the bytes left under the byte limit at
            that size, so a batch of large casts does not push the mailbox past its byte limit and
            shut out every call for as long as the backlog lasts;
          - an empty mailbox has room for one message however large, as it admits any core message.

        With no room, the second value is a future resolved at the next release or when the mailbox
        closes; the room is then to be asked again. It is registered before the caller can yield, so
        no release in between is missed, and a reader with no room waits instead of spinning."""
        if self._closed:
            done = asyncio.get_running_loop().create_future()
            done.set_result(None)
            return 0, done
        room = min(want, self.room)
        if largest > 0:
            room = min(room, max(0, self.limits.max_bytes - self.bytes) // largest)
        if self.depth == 0:
            room = max(room, 1)
        if room > 0:
            return room, None
        released = asyncio.get_running_loop().create_future()
        self._released.append(released)
        return 0, released

    def _wake_released(self) -> None:
        """Resolve every future vacancy handed out (one whose waiter was cancelled is passed over)."""
        released, self._released = self._released, []
        for future in released:
            if not future.done():
                future.set_result(None)

    # --- the subscriptions the mailbox is fed from ---

    def watch(self, sub: Any) -> None:
        """Feed the mailbox from sub: its pending messages count towards the depth, and the
        messages the library discards on it count as nats_dropped."""
        self._feeds.append(sub)

    def count_library_drop(self, err: Exception) -> bool:
        """Count err when it is the NATS library discarding a message bound for this mailbox (it
        reports one error per discarded message). False for any other error."""
        if isinstance(err, SlowConsumerError) and any(err.sub is sub for sub in self._feeds):
            self.nats_dropped += 1
            return True
        return False

    @property
    def closed(self) -> bool:
        return self._closed

    def close(self) -> None:
        """Stop taking messages in: the thrall is stopping. What is already admitted is still
        finished; what still waits in the library is not, so it no longer counts towards the depth."""
        self._closed = True
        self._closing.set()
        self._feeds = []
        self._wake_released()

    async def wait_closed(self) -> None:
        """Return once the mailbox is closed."""
        await self._closing.wait()

    # --- the heartbeat ---

    def snapshot(self) -> dict:
        """The heartbeat payload, in the wire field order. The counters are omitted while zero (the
        Go omitempty tags), so a thrall that never dropped or refused anything reports the shape it
        always did, plus the limit its depth is read against."""
        m = {
            "mailbox_depth": self.depth + sum(sub.pending_msgs for sub in self._feeds),
            "mailbox_latency_ms": self.last_ms,
            "processed_total": self.processed,
        }
        if self.expired_total > 0:
            m["expired_total"] = self.expired_total
        if self.running > 0:
            m["in_flight"] = self.running
        if self.panics > 0:
            m["panics_total"] = self.panics
        m["mailbox_max"] = self.limits.max
        if self.overloaded > 0:
            m["overloaded_total"] = self.overloaded
        if self.dropped > 0:
            m["dropped_total"] = self.dropped
        if self.nats_dropped > 0:
            m["nats_dropped_total"] = self.nats_dropped
        if self.poisoned > 0:
            m["poison_total"] = self.poisoned
        return m


@dataclass
class _OverloadEpisode:
    """What one overload episode turned away, reported when it ends."""

    refused: int = 0
    dropped: int = 0


class _NoMailbox:
    """What an edge thrall reports in place of mailbox metrics: it has no mailbox, so every sample
    is zero - the shape the lord's reaper expects."""

    @staticmethod
    def snapshot() -> dict:
        return {"mailbox_depth": 0, "mailbox_latency_ms": 0.0, "processed_total": 0}


class _MailboxQueue:
    """The serialized side of a mailbox: admitted messages wait here in arrival order, and one
    worker hands them, one at a time, to the behaviour that handles them. A job is a coroutine
    function that handles one message and ends it in the mailbox. Admission bounds the queue, so it
    never holds more than the mailbox limit."""

    def __init__(self, mailbox: _Mailbox, log: Any) -> None:
        self._queue: asyncio.Queue = asyncio.Queue(maxsize=mailbox.limits.max)
        self._log = log

    def put(self, job: Callable[[], Any]) -> None:
        self._queue.put_nowait(job)

    async def run(self) -> None:
        """The worker. A job answers its own handler's failures, so an exception that escapes one
        happened while answering (the bus went away mid-reply); it is logged and the worker goes on."""
        while True:
            job = await self._queue.get()
            try:
                await job()
            except Exception as ex:  # noqa: BLE001
                self._log.error("handling a message failed outside its handler", err=repr(ex))
            finally:
                self._queue.task_done()

    async def join(self) -> None:
        """Return once every job put so far has finished."""
        await self._queue.join()


def _library_pending_limits(limits: _MailboxLimits, max_payload: int) -> tuple[int, int]:
    """The pending limits (messages, bytes) of a subscription that feeds the mailbox.

    Bytes: the mailbox bound plus one message of the largest size the bus carries. The library
    sees a message before the mailbox does, and an empty mailbox admits a message of any size; at
    exactly max_bytes the library would discard a message larger than that first. nats-py discards
    once its pending bytes reach the limit (>=), hence one byte more, so a message fits exactly as
    it would in the Go SDK. Saturated at int64, as the limits themselves are.

    Messages: nats-py parses everything one socket read brought in without yielding to the event
    loop, so a burst lands in the library's queue before the reading task can judge any of it; at
    the mailbox limit a burst larger than the mailbox would be discarded by the library - a call
    lost in silence instead of answered "overloaded". The count keeps the library's own default
    (raised to the mailbox limit, should that be larger), the backstop it always was for a reader
    that cannot keep up; the byte limit above is what bounds the memory."""
    return (max(limits.max, DEFAULT_SUB_PENDING_MSGS_LIMIT),
            min(limits.max_bytes + max_payload + 1, _INT64_MAX))


async def _subscribe_mailbox(nc: Any, subject: str, mailbox: _Mailbox) -> Any:
    """Subscribe to a subject that feeds the mailbox, with the library's pending limits as above;
    what the library still discards there is counted (see _nats_error_cb)."""
    msgs_limit, bytes_limit = _library_pending_limits(mailbox.limits, nc.max_payload)
    sub = await nc.subscribe(subject, pending_msgs_limit=msgs_limit, pending_bytes_limit=bytes_limit)
    mailbox.watch(sub)
    return sub


def _open_or_warn(identified: bool, subject: str, data: bytes, log: Any) -> Optional[tuple[dict, Identity]]:
    """_open_message, or log and return None for a message no handler may see."""
    try:
        return _open_message(identified, subject, data)
    except _ForeignMessage:
        log.warn("message dropped: it is not what its subject says", subject=subject)
    except ValueError:
        log.warn("dropping a message that is not an envelope", subject=subject)
    return None


async def _read_mailbox(sub: Any, mailbox: _Mailbox, log: Any,
                        on_call: Callable[[dict, Any, _Letter], Any],
                        on_cast: Callable[[dict, _Letter], Any], identified: bool = False) -> None:
    """The reading task of a mailbox subscription: every call and cast is admitted or turned away
    the moment it is read, before it is decoded. An admitted one goes to on_call / on_cast (which
    queue it, or answer it at once and release it); a call that does not fit is answered
    "overloaded" right here, a cast is dropped - neither reaches a handler. Anything else on the
    subject (info) is out of band and ignored. Reading stops when the mailbox closes.

    With identities on the verb is followed by the caller and the operation, and a message that does not
    stand by them, or wants its reply anywhere but in an inbox of its caller, is dropped unanswered."""
    async for msg in sub.messages:
        if mailbox.closed:
            return
        if identified:
            sent = _parse_from(msg.subject)
            verb = sent.verb if sent is not None else ""
            if not _may_answer(msg):
                log.warn("message dropped: it wants its reply elsewhere than in an inbox of its sender",
                         subject=msg.subject)
                continue
        else:
            verb = msg.subject.rsplit(".", 1)[-1]
        size = len(msg.data)
        if verb == "call":
            letter = mailbox.admit(size)
            if letter is None:
                if msg.reply:
                    mailbox.refuse_call()
                    await _answer_overloaded(msg, mailbox, log, identified)
                else:
                    mailbox.drop_cast()  # nobody waits for the answer: it goes as a cast does
                continue
            opened = _open_or_warn(identified, msg.subject, msg.data, log)
            if opened is None:
                mailbox.release(letter)
                continue
            e, letter.caller = opened
            await _maybe(on_call(e, msg, letter))
        elif verb == "cast":
            letter = mailbox.admit(size)
            if letter is None:
                mailbox.drop_cast()  # not even decoded: under a flood this is the cheap path
                continue
            opened = _open_or_warn(identified, msg.subject, msg.data, log)
            if opened is None:
                mailbox.release(letter)
                continue
            e, letter.caller = opened
            await _maybe(on_cast(e, letter))


async def _answer_overloaded(msg: Any, mailbox: _Mailbox, log: Any, identified: bool = False) -> None:
    """Answer a call the mailbox refused (it is counted already). A message no handler may see
    is not answered, as an admitted one would not be either. An answer that cannot be sent - the
    connection is reconnecting with its buffer full, or closed - is only logged: the caller times
    out instead, and the reading task must go on, or the thrall would heartbeat on while deaf."""
    try:
        e, _ = _open_message(identified, msg.subject, msg.data)
    except ValueError:
        return
    try:
        await msg.respond(_encode(_overloaded_reply(e, mailbox.limits.max, mailbox.limits.max_bytes)))
    except Exception as ex:  # noqa: BLE001
        log.debug("answering a refused call failed", subject=msg.subject, err=repr(ex))


# nats-py logs an asynchronous error here when it is given no error callback of its own.
_nats_log = logging.getLogger("nats.aio.client")


def _nats_error_cb(mailbox: _Mailbox) -> Callable[[Exception], Any]:
    """The connection's error callback: a message the library discarded on its way to the mailbox
    is counted there (nats-py reports each one); every other error is logged as nats-py does when
    it has no callback."""
    async def on_error(err: Exception) -> None:
        if not mailbox.count_library_drop(err):
            _nats_log.error("nats: encountered error", exc_info=err)

    return on_error


class _DeadlineGate:
    """Stands in front of a thrall's call handlers and turns away calls whose caller has already
    stopped waiting. It is consulted once the mailbox lock is held, i.e. at the last moment before
    the handler would run. It only counts and answers a dropped call; the caller releases it from
    the mailbox."""

    def __init__(self, mailbox: _Mailbox, log: Any) -> None:
        self._skew_ms = _deadline_skew_ms()
        self._mailbox = mailbox
        self._log = log

    def drop(self, e: dict) -> Optional[dict]:
        """Return None for a live call. For an expired one, count it as expired (not as processed),
        log it, and return the "deadline_exceeded" reply to send to the caller."""
        overdue = _overdue_ms(e, int(time.time() * 1000), self._skew_ms)
        if overdue is None:
            return None
        return self.expire(e, overdue)

    def expire(self, e: dict, overdue: int) -> dict:
        """Turn away a call whose deadline passed overdue ms ago: count it as expired, log it, and
        return the "deadline_exceeded" reply to send to the caller."""
        self._mailbox.expired()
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

    Its calls come through the thrall's mailbox like any other, so the mailbox limit bounds how
    many run and wait together; a call stays in the mailbox until it has finished. Within that, a
    call that finds every slot taken waits for one; if its deadline passes first it is dropped
    right then - unexecuted, accounted and answered exactly as the deadline gate drops a call - so
    calls nobody waits for any more do not pile up behind slow handlers. A call without a deadline
    waits as long as it takes. Slots are handed out in arrival order, but a concurrent thrall makes
    no ordering promise."""

    def __init__(self, limit: int, gate: _DeadlineGate, mailbox: _Mailbox, log: Any) -> None:
        self._limit = limit
        self._gate = gate
        self._mailbox = mailbox
        self._log = log
        self._active = 0
        self._waiting: deque = deque()  # futures of calls waiting for a slot, oldest first
        self._pending: set = set()  # the task of every call submitted and not yet finished

    def submit(self, e: dict, respond: Callable[[dict], Any], handle: Callable[[], Any], letter: _Letter) -> None:
        """Take one call the mailbox admitted (as letter) and return at once. handle runs on the
        call's own task when a slot is free and the call's caller is still waiting; otherwise the
        call is dropped and respond is awaited with the deadline_exceeded reply. Either way the
        call leaves the mailbox when its task ends."""
        task = asyncio.ensure_future(self._serve(e, respond, handle, letter))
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

    async def _serve(self, e: dict, respond, handle, letter: _Letter) -> None:
        ran = False
        try:
            if not await self._acquire(e):
                overdue = int(time.time() * 1000) - int(e.get("deadline") or 0)
                await respond(self._gate.expire(e, overdue))
                return
            try:
                # The slot may have come free at the very moment the deadline passed; the gate
                # decides, as it does for the mailbox, at the last moment before the handler would run.
                expired = self._gate.drop(e)
                if expired is not None:
                    await respond(expired)
                    return
                self._mailbox.started()
                ran = True
                await handle()
            finally:
                self._release()
        finally:
            if ran:
                self._mailbox.finish(letter)
            else:  # dropped past its deadline, or cancelled while it waited for a slot
                self._mailbox.release(letter)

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
    subject = _cast_subject(nc, app, target, op)
    own = _owners.get(nc)
    deadline = time.monotonic() + timeout
    stream = _stream(app, target)
    await _ensure_mailbox(nc, stream, target, deadline)
    e = _cast_envelope(trace, target, op, payload, idempotency_key)
    # The stream drops a second message with the same id, whoever sent it, so the key has to be the
    # sender's own here as well.
    msg_id = _scope_key(Identity(own.name) if own is not None else UNKNOWN_CALLER, idempotency_key or "")
    headers = {_DEDUP_HEADER: msg_id} if msg_id else None
    # stream= makes the server reject the write unless the target's mailbox is the one storing it.
    await _jetstream(nc).publish(subject, _encode(e), timeout=_remaining(deadline),
                                 stream=stream, headers=headers)


async def _ensure_mailbox(nc: Any, stream: str, target: str, deadline: float) -> None:
    known = _known_mailboxes.setdefault(nc, set())
    if stream in known:
        return
    try:
        await _jetstream(nc, timeout=_remaining(deadline)).stream_info(stream)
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


# How long a delivery ledger entry outlives its last write (the bucket's max age): it clears the
# orphans of casts acked by a process that died before it could delete their entry.
_DELIVERY_TTL = 24 * 60 * 60  # seconds


def _delivery_key(app: str, name: str, stream_seq: int) -> str:
    """The ledger key of the cast stored at stream_seq in the durable mailbox of thrall name."""
    return f"{app}.{name}.{stream_seq}"


class _DeliveryLedger:
    """How many times a durable thrall has started its handler on each redelivered cast that has not
    finished yet, kept in the KV bucket _DELIVERY_BUCKET, so a cast that keeps crashing the thrall
    is given up as poison after max_deliver starts (mirrors the Go and TS SDKs).

    Only a start on a redelivery is recorded: the first delivery reads and writes nothing, so the hot
    path stays as it was, and a poison cast gets at most max_deliver starts. A cast fetched in a
    batch a crash cut short before its turn comes back with a higher delivery count but no entry,
    so its count begins with its first real start and the innocent rest of the batch survives a
    crash loop. A finished cast's entry is deleted; an orphan expires with the bucket's max age.

    The ledger never gives up a cast it cannot account for. A bucket that can be neither opened nor
    created turns the ledger off, with one warning when the thrall starts; a read or a write that
    fails lets the handler run with its start not counted, with one warning per stretch of
    failures."""

    def __init__(self, kv: Any, app: str, name: str, max_deliver: int, log: Any) -> None:
        self.max_deliver = max_deliver
        self._kv = kv  # None while the ledger is off
        self._app = app
        self._name = name
        self._log = log
        self._failing = False  # inside a stretch of failed reads or writes, already warned about

    @classmethod
    async def open(cls, js: Any, app: str, name: str, max_deliver: int, log: Any) -> "_DeliveryLedger":
        """Attach to the bucket the lord provisions, creating it the way the lord does when it is
        missing (a lord that predates the ledger). The ledger is off when neither works."""
        try:
            kv = await cls._bucket(js)
        except Exception as ex:  # noqa: BLE001
            log.warn("delivery ledger unavailable: a durable cast that keeps crashing the thrall is never "
                     "given up as poison", bucket=_DELIVERY_BUCKET, err=repr(ex))
            kv = None
        return cls(kv, app, name, max_deliver, log)

    @staticmethod
    async def _bucket(js: Any) -> Any:
        try:
            return await js.key_value(_DELIVERY_BUCKET)
        except BucketNotFoundError:
            pass
        config = KeyValueConfig(bucket=_DELIVERY_BUCKET, history=1, ttl=_DELIVERY_TTL, storage=StorageType.FILE)
        try:
            return await js.create_key_value(config)
        except Exception as create_err:  # noqa: BLE001
            try:  # another thrall, or the lord, may have created it in the meantime
                return await js.key_value(_DELIVERY_BUCKET)
            except Exception:  # noqa: BLE001
                raise create_err from None

    def is_poison(self, starts: int) -> bool:
        """Whether a cast whose handler has started starts times on redeliveries (plus once, not
        recorded, on its first delivery) has used up its starts."""
        return starts >= self.max_deliver - 1

    async def starts(self, stream_seq: int) -> Optional[int]:
        """The handler starts recorded for the cast at stream_seq, 0 when there are none. None when
        the ledger cannot tell (it is off, or the read failed): the cast is then not accounted for."""
        if self._kv is None:
            return None
        key = self._key(stream_seq)
        try:
            entry = await self._kv.get(key)
        except KeyNotFoundError:  # also a deleted entry
            self._failing = False
            return 0
        except Exception as ex:  # noqa: BLE001
            self._failed(ex)
            return None
        self._failing = False
        value = entry.value or b""
        if re.fullmatch(rb"[0-9]+", value):
            return int(value)
        self._log.warn("unreadable delivery ledger entry, taken as no handler starts",
                       key=key, value=value.decode(errors="replace"))
        return 0

    async def record(self, stream_seq: int, starts: int) -> bool:
        """Record that the handler has started starts times on the cast at stream_seq. False when
        the write failed: the start is not counted."""
        try:
            await self._kv.put(self._key(stream_seq), str(starts).encode())
        except Exception as ex:  # noqa: BLE001
            self._failed(ex)
            return False
        self._failing = False
        return True

    async def forget(self, stream_seq: int) -> None:
        """Delete the entry of the cast at stream_seq, which is finished. A failure leaves an
        orphan that the bucket's max age clears."""
        try:
            await self._kv.delete(self._key(stream_seq))
        except Exception as ex:  # noqa: BLE001
            self._log.debug("deleting a delivery ledger entry failed", key=self._key(stream_seq), err=repr(ex))

    def _key(self, stream_seq: int) -> str:
        return _delivery_key(self._app, self._name, stream_seq)

    def _failed(self, ex: Exception) -> None:
        if not self._failing:
            self._failing = True
            self._log.warn("delivery ledger failed: durable casts run with their handler starts not counted "
                           "until it works again", bucket=_DELIVERY_BUCKET, err=repr(ex))


# --- reading a stream (mirrors the Go SDK's pull.go) ---

# What the server says in the Status header when a request ends without a message.
_STATUS_NO_MESSAGES = "404"
_STATUS_TIMEOUT = "408"  # expired, or other requests of the consumer wait for what there is

# The limit of a batch in bytes. A server disconnects a client to which it has more to send than its
# max_pending, 64 MB by default, and what was on the way is then lost: an event of a replay for good,
# a cast until its ack wait is over.
_PULL_MAX_BYTES = 8 * 1024 * 1024

# The limit of the messages asked for at once when each is asked for on its own. How large they are is not
# known beforehand, so each counts for the largest there can be. Identities exist only on the embedded
# server, whose max_pending is the default.
_PULL_SINGLY_MAX_BYTES = 32 * 1024 * 1024

# How long (seconds) a fetch that has a message already waits for more of them. A consumer at its limit of
# unacknowledged messages keeps a request to itself until it expires.
_PULL_MORE_WAIT = 0.1

# Room for what the server counts into a message's size besides its headers and data: the subject and
# the ack subject.
_PULL_OVERHEAD = 8 * 1024


class _Inbox:
    """Collects what arrives under a subject prefix that nobody else can guess. Any thrall may publish into
    any inbox, and the name nats-py gives one can be computed from another."""

    def __init__(self, nc: Any) -> None:
        self._nc = nc
        self.prefix = f"{nc.new_inbox()}.{secrets.token_hex(16)}."  # of the subjects it listens on
        self.arrived: deque = deque()  # and not read yet, in order
        self._news = asyncio.Event()  # set whenever something arrives
        self._sub: Any = None

    async def open(self) -> "_Inbox":
        # Only what was asked for arrives, so the requests are the limit. One of its own the
        # subscription would keep by dropping messages.
        self._sub = await self._nc.subscribe(
            self.prefix + "*", cb=self._receive, pending_msgs_limit=-1, pending_bytes_limit=-1)
        return self

    async def close(self) -> None:
        with contextlib.suppress(nats.errors.Error):  # a connection that is closing ends it as well
            await self._sub.unsubscribe()

    async def _receive(self, msg: Any) -> None:
        self.arrived.append(msg)
        self._news.set()

    async def next(self, deadline: float) -> Any:
        """The next message, or None when none comes before the deadline."""
        while not self.arrived:
            self._news.clear()
            try:
                await asyncio.wait_for(self._news.wait(), deadline - time.monotonic())
            except asyncio.TimeoutError:
                return None
        return self.arrived.popleft()


class _Puller:
    """Fetches the messages of one pull consumer, in place of nats-py's PullSubscription.fetch, which
    cannot limit a batch in bytes. It is for one reader: a fetch must end before the next begins."""

    def __init__(self, nc: Any, stream: str, consumer: str) -> None:
        self._nc = nc
        self._across = nc in _owners  # the stream is in another account; see _fetch_singly
        self._next = f"{_api_prefix(nc)}.CONSUMER.MSG.NEXT.{stream}.{consumer}"  # takes requests for messages
        self._inbox = _Inbox(nc)
        self._requests = 0  # made so far; numbers the subject of each one's answers

    async def open(self) -> "_Puller":
        await self._inbox.open()
        return self

    async def close(self) -> None:
        """End the subscription. The consumer stays; what it has handed out and nobody acknowledged is
        delivered again."""
        await self._inbox.close()

    async def fetch(self, batch: int, timeout: float) -> list:
        """What the consumer has to deliver, at most batch messages. Waits up to timeout seconds for the
        first one and returns an empty list when none came. It does not wait for the batch to fill up,
        and large messages come in batches of fewer. Raises when the server refuses to deliver."""
        # The previous fetch may have given up while its messages were on the way.
        msgs = self._take(batch)
        if msgs:
            return msgs
        deadline = time.monotonic() + timeout
        if self._across:
            return await self._fetch_singly(batch, timeout, deadline)
        request, expires = await self._request(batch, timeout, no_wait=True)
        asked_again = False
        while len(msgs) < batch:
            m = await self._inbox.next(deadline)
            if m is None:
                break
            if not _is_status(m):
                msgs.append(m)
                continue
            if m.subject != request:
                continue  # the end of a request that an earlier fetch did not wait for
            if msgs:
                break  # that was all there is, or all that fits
            _raise_if_refused(m)
            now = time.monotonic()
            if now >= expires:
                break
            if asked_again:
                continue  # asking over and over would not bring a message any sooner
            # Turned away before its time: there is nothing, or other requests wait for what there is.
            # One that waits is answered only once it has been filled, so it asks for a single message.
            asked_again, batch = True, 1
            request, expires = await self._request(batch, deadline - now, no_wait=False)
        return msgs

    async def _fetch_singly(self, batch: int, timeout: float, deadline: float) -> list:
        """fetch from a stream in another account: it asks for each message on its own. To the server an
        empty message is the end of an answer on its way between accounts, and a stored message may be
        empty. What comes after it in a batch would be lost until the consumer delivers it again, and each
        such loss counts as a failed delivery."""
        earlier = self._requests
        window = max(1, _PULL_SINGLY_MAX_BYTES // self._nc.max_payload)
        msgs: list = []
        await self._request(1, timeout, no_wait=False)
        unanswered = 1
        more = True  # until a request comes back without a message
        while unanswered > 0:
            m = await self._inbox.next(deadline)
            if m is None:
                break
            if _is_status(m):
                if int(m.subject[len(self._inbox.prefix):]) <= earlier:
                    continue  # the end of a request that an earlier fetch did not wait for
                unanswered -= 1
                more = False
                if not msgs:
                    _raise_if_refused(m)
                continue
            unanswered -= 1
            msgs.append(m)
            # Ask for more as the answers come, half a window at a time.
            if not more or unanswered > window / 2:
                continue
            # The requests on the way have a claim on what the last message says is pending behind it.
            for _ in range(unanswered, min(window, batch - len(msgs), m.metadata.num_pending)):
                await self._request(1, _PULL_MORE_WAIT, no_wait=True)
                unanswered += 1
        return msgs

    def _take(self, batch: int) -> list:
        """The messages that are here already, at most batch of them."""
        msgs: list = []
        while self._inbox.arrived and len(msgs) < batch:
            m = self._inbox.arrived.popleft()
            if not _is_status(m):
                msgs.append(m)
        return msgs

    async def _request(self, batch: int, timeout: float, no_wait: bool) -> tuple[str, float]:
        """Ask the consumer for messages. Returns the subject under which the server reports on the
        request and the time when the request expires: a little before the timeout, so that the server
        does not deliver to a fetch that has just given up."""
        wait = timeout * 0.9
        body = {"batch": batch, "max_bytes": self._max_bytes(), "expires": int(wait * 1_000_000_000), "no_wait": no_wait}
        self._requests += 1
        subject = f"{self._inbox.prefix}{self._requests}"
        expires = time.monotonic() + wait
        await self._nc.publish(self._next, json.dumps(body).encode(), reply=subject)
        return subject, expires

    def _max_bytes(self) -> int:
        """The limit of a batch in bytes. A single message always fits, or it would never come."""
        return max(_PULL_MAX_BYTES, self._nc.max_payload + _PULL_OVERHEAD)


def _is_status(msg: Any) -> bool:
    """Tell a word of the server's about a request from a message of the stream. Each of them may carry
    a Status header and no data, but only a message of the stream says where it is to be acknowledged."""
    return not msg.reply


def _raise_if_refused(status: Any) -> None:
    """Raise when the server ended a request for another reason than that there is nothing to deliver."""
    headers = status.headers or {}
    code = headers.get("Status")
    if code not in (_STATUS_NO_MESSAGES, _STATUS_TIMEOUT):
        raise RuntimeError(f"the server refused to deliver: {code} {headers.get('Description', '')}".rstrip())


# Durable consumer tuning (mirrors the Go/TS SDKs). Fetching a batch amortizes the per-message
# server round-trip a fetch(1) loop pays per cast; the batch is processed and acked in arrival
# order, so FIFO holds in the happy path. A batch is never larger than the room left in the
# mailbox. The consumer config below applies only to a consumer this SDK creates: one that exists
# already is attached as it is, and its own ack wait is read back. max_ack_pending (>= batch)
# bounds the in-flight unacked casts the server hands out.
_DURABLE_BATCH = 128
_DURABLE_FETCH_TIMEOUT = 1  # seconds, at most; keeps the loop turning
_DURABLE_ACK_WAIT = 30  # seconds; also what is assumed when the consumer's own cannot be read
_DURABLE_MAX_ACK_PENDING = 512


class _DurableConsumer:
    """The durable side of a thrall's mailbox: casts pulled from its JetStream consumer with
    explicit ack. While the thrall is down, casts accumulate in the stream (the lord created it)
    and are drained on its return. At-least-once -> on_cast must be idempotent.

    It fetches only as many casts as the mailbox has room for (_Mailbox.vacancy): by count, and by
    bytes at the size of the largest cast of its previous batch; the first batch, of casts of a size
    not known yet, is bounded only by count and by what the server can send at once (_Puller). With no
    room it waits for the next release. Every cast of a batch is entered into the mailbox the moment
    it is fetched, so the whole batch counts towards the depth and the bytes; it is never refused,
    the consumer already has it. on_cast(envelope, letter, ack_sync) handles one cast and ends its
    letter; ack_sync acknowledges the cast synchronously, for a handler that escalates and must not
    have it redelivered into a crash loop, and never raises. Each cast is acked after on_cast
    returns, in arrival order. An ack that fails is logged and the consumer goes on: the server
    redelivers the cast after the ack wait (at-least-once).

    A cast whose handler keeps crashing the thrall (a crash, an OOM kill: the process dies with the
    cast unacknowledged) is given up as poison once its handler has started max_deliver times
    (AETHER_MAX_DELIVER): when its turn comes again it is terminated without a handler, logged and
    counted in the mailbox. The starts are counted in a _DeliveryLedger, from the second delivery
    on.

    Every fetched cast not yet acked - waiting for its turn or running - is reported in progress
    every ack wait / 3, so neither a slow handler nor a long batch is redelivered while the process
    lives and stays connected. (After an outage the server may answer several requests at once; what
    is more than one fetch takes is reported from its own fetch on.) A handler that blocks the event
    loop holds the reports up too.

    Closing the mailbox (a drain) stops it: nothing more is fetched, the cast being handled is
    finished and acked, and the rest of the batch is let go unacknowledged - its places in the
    mailbox freed, the casts redelivered by the server to the next process after the ack wait.
    Handling up to a whole batch could outlast the lord's grace period, and nothing is lost."""

    def __init__(self, nc: Any, app: str, name: str, mailbox: _Mailbox, log: Any,
                 on_cast: Callable[[dict, _Letter, Callable[[], Any]], Any]) -> None:
        self._nc = nc
        self._app = app
        self._name = name
        self._mailbox = mailbox
        self._log = log
        self._on_cast = on_cast
        self._unacked: deque = deque()  # the fetched casts not yet settled, in arrival order
        self._largest = 0  # the size of the largest cast of the previous batch; 0 while unknown
        max_deliver = _positive_int_env(_ENV_MAX_DELIVER, DEFAULT_MAX_DELIVER)
        self._ledger = _DeliveryLedger(None, app, name, max_deliver, log)  # off until run opens its bucket

    async def run(self) -> None:
        """Fetch and handle casts until the mailbox closes."""
        if not await self._attach():
            return
        self._ledger = await _DeliveryLedger.open(_jetstream(self._nc), self._app, self._name,
                                                  self._ledger.max_deliver, self._log)
        ack_wait = await self._ack_wait()
        try:
            casts = await _Puller(self._nc, _stream(self._app, self._name), self._name).open()
        except Exception as ex:  # noqa: BLE001
            self._log.error("durable consumer setup failed", err=repr(ex))
            return
        reporter = asyncio.create_task(self._report_in_progress(ack_wait / 3))
        # A cast is not reported until its fetch returns: a fetch as long as the ack wait would let
        # the first casts of a batch expire on their way in.
        fetch_timeout = min(_DURABLE_FETCH_TIMEOUT, ack_wait / 3)
        try:
            while not self._mailbox.closed:
                n, released = self._mailbox.vacancy(_DURABLE_BATCH, self._largest)
                if released is not None:
                    await released  # the next release, or the mailbox closing
                    continue
                try:
                    msgs = await self._unless_closed(casts.fetch(n, fetch_timeout))
                except Exception as ex:  # noqa: BLE001  (refused, or the bus is away; try again shortly)
                    self._log.warn("fetching durable casts failed; retrying", err=repr(ex))
                    await self._unless_closed(asyncio.sleep(fetch_timeout))
                    continue
                if msgs:
                    self._largest = max(len(m.data) for m in msgs)
                    await self._handle(msgs)
        finally:
            reporter.cancel()
            await casts.close()

    async def _attach(self) -> bool:
        """Create the durable consumer, or attach to the one that exists; False when neither works. With
        an identity the lord has created it and the thrall may not: a consumer can be told to deliver
        anywhere in the account of its stream."""
        try:
            if self._nc is None:
                raise NoStorageError
            if self._nc in _owners:
                await self._consumer_info()
                return True
            await _jetstream(self._nc).pull_subscribe(
                _sub_cast(self._app, self._name),
                durable=self._name,
                stream=_stream(self._app, self._name),
                config=ConsumerConfig(
                    deliver_policy=DeliverPolicy.ALL,
                    ack_wait=_DURABLE_ACK_WAIT,
                    max_ack_pending=_DURABLE_MAX_ACK_PENDING,
                ),
            )
            return True
        except Exception as ex:  # noqa: BLE001
            self._log.error("durable consumer setup failed", err=repr(ex))
            return False

    async def _consumer_info(self) -> ConsumerInfo:
        return await _jetstream(self._nc).consumer_info(_stream(self._app, self._name), self._name)

    async def _ack_wait(self) -> float:
        """The consumer's own ack wait in seconds (nats-py converts it from nanoseconds), or the
        default when it cannot be read."""
        try:
            ack_wait = (await self._consumer_info()).config.ack_wait
        except Exception as ex:  # noqa: BLE001
            self._log.warn("reading the durable consumer's ack wait failed, assuming the default",
                           err=repr(ex), ack_wait_s=_DURABLE_ACK_WAIT)
            return _DURABLE_ACK_WAIT
        return ack_wait if ack_wait and ack_wait > 0 else _DURABLE_ACK_WAIT

    async def _handle(self, msgs: list) -> None:
        """Handle one fetched batch in arrival order, each cast settled after its handler. A drain
        ends the batch before the next cast's turn."""
        waiting = deque((m, self._mailbox.enter(len(m.data))) for m in msgs)
        self._unacked.extend(msgs)
        try:
            while waiting and not self._mailbox.closed:
                m, letter = waiting.popleft()  # from here on, the letter is this turn's to end
                await self._take_turn(m, letter)
        finally:
            # What a drain (or a cancel) leaves of the batch stays unacknowledged, to be redelivered;
            # only its places in the mailbox are given back.
            for _, letter in waiting:
                self._mailbox.release(letter)
            self._unacked.clear()

    async def _take_turn(self, m: Any, letter: _Letter) -> None:
        """Handle the cast m, whose turn has come, and settle it: acked once its handler is done,
        or terminated without one when it is poison. Ends its letter either way."""
        opened = _open_or_warn(self._nc in _owners, m.subject, m.data, self._log)
        if opened is None:
            self._mailbox.release(letter)  # acked all the same, or it would come back forever
            await self._ack(m)
            return
        e, letter.caller = opened

        # A redelivered cast's handler may have crashed the thrall: count this start, or give up.
        meta = m.metadata
        seq, deliveries = meta.sequence.stream, meta.num_delivered
        recorded = False  # whether this start is in the ledger, its entry deleted once the handler is done
        if deliveries > 1:
            starts = await self._ledger.starts(seq)
            if starts is not None:
                if self._ledger.is_poison(starts):
                    await self._give_up(m, e, letter, seq, deliveries, starts)
                    return
                recorded = await self._ledger.record(seq, starts + 1)

        acked = False  # by the handler itself, on its way to escalate

        async def ack_sync() -> None:
            # The handler escalates and the process dies right after this ack: the entry goes first.
            nonlocal recorded, acked
            if recorded:
                recorded = False
                await self._ledger.forget(seq)
            self._unacked.popleft()  # m: casts are settled in arrival order
            acked = True
            try:
                await m.ack_sync()
            except Exception as ex:  # noqa: BLE001
                # The escalation goes on all the same: the cast comes back after the ack wait.
                self._log.warn("acknowledging an escalated durable cast failed, the server redelivers it",
                               stream_seq=seq, err=repr(ex))

        await self._on_cast(e, letter, ack_sync)
        if not acked:
            await self._ack(m)
        if recorded:
            await self._ledger.forget(seq)

    async def _give_up(self, m: Any, e: dict, letter: _Letter, seq: int, deliveries: int, starts: int) -> None:
        """Terminate the poison cast m without a handler, so the server never delivers it again."""
        self._unacked.popleft()  # m: casts are settled in arrival order
        try:
            await m.term()
        except Exception as ex:  # noqa: BLE001
            # It comes back after the ack wait with its entry kept, and is given up then.
            self._mailbox.release(letter)
            self._log.warn("terminating a poison durable cast failed, it is given up when it comes back",
                           stream_seq=seq, err=repr(ex))
            return
        self._mailbox.give_up(letter)
        self._log.error(f"durable cast given up as poison after {starts + 1} handler starts "
                        f"(max_deliver {self._ledger.max_deliver})",
                        op=e.get("op") or "", id=e.get("id") or "", trace=e.get("trace") or "",
                        stream_seq=seq, deliveries=deliveries)
        await self._ledger.forget(seq)

    async def _ack(self, m: Any) -> None:
        """Acknowledge the settled cast m. An ack that fails (the bus is away) leaves the cast to be
        redelivered after the ack wait; the consumer goes on with the next one."""
        self._unacked.popleft()  # m: casts are settled in arrival order
        try:
            await m.ack()
        except Exception as ex:  # noqa: BLE001
            self._log.warn("acknowledging a durable cast failed, the server redelivers it",
                           subject=m.subject, err=repr(ex))

    async def _report_in_progress(self, every: float) -> None:
        """Tell the server, every interval, that each fetched cast not yet acked is still being
        worked on, which restarts its ack wait."""
        while True:
            await asyncio.sleep(every)
            for m in list(self._unacked):
                try:
                    await m.in_progress()
                except Exception as ex:  # noqa: BLE001
                    self._log.debug("reporting a durable cast in progress failed", err=repr(ex))

    async def _unless_closed(self, aw: Awaitable[Any]) -> Any:
        """The result of aw, or None when the mailbox closes first; aw is then abandoned (a fetch
        cut short leaves what it was sent unacknowledged, to be redelivered)."""
        work = asyncio.ensure_future(aw)
        closing = asyncio.ensure_future(self._mailbox.wait_closed())
        try:
            done, _ = await asyncio.wait((work, closing), return_when=asyncio.FIRST_COMPLETED)
        finally:
            closing.cancel()
            if not work.done():
                work.cancel()
                # A fetch may fail before the cancel reaches it, when the connection closes under it (a
                # drain, a crash); nobody waits for that outcome any more.
                work.add_done_callback(_discard_outcome)
        return work.result() if work in done else None


def _discard_outcome(task: asyncio.Future) -> None:
    """Retrieve the outcome of an abandoned task, so its exception is not reported as unhandled."""
    if not task.cancelled():
        task.exception()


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


async def _self_terminate(dying_breath: Callable[[], Awaitable[None]], log: Any, message: str,
                          **fields: Any) -> None:
    """End a thrall whose handler escalated: give the dying breath, log message and exit with an
    abnormal code. The exit is certain - a thrall that asked to crash must not live on - so a dying
    breath that fails (the bus is away) is logged and the process exits all the same; the lord then
    learns of the exit without its reason."""
    try:
        await dying_breath()
    except Exception as ex:  # noqa: BLE001
        log.warn("the dying breath failed, the lord sees the exit without its reason", err=repr(ex))
    finally:
        log.error(message, **fields)
        _exit_process(1)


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
    # Exactly one of cmd and exec (below): cmd is a shell command line, run as `sh -c '<cmd>'`.
    cmd: str = ""
    restart: str = ""  # permanent | transient | temporary (default permanent)
    durable: bool = False  # true -> casts go through JetStream
    event_log: bool = False  # true -> provision an event-sourcing log (append/rebuild)
    mailbox_max: int = 0  # mailbox limit in messages (0 = DEFAULT_MAILBOX_MAX)
    mailbox_max_bytes: int = 0  # mailbox limit in bytes (0 = DEFAULT_MAILBOX_MAX_BYTES)
    max_deliver: int = 0  # handler starts a durable cast gets before it is poison (0 = DEFAULT_MAX_DELIVER)
    # The other way to start: an argv run directly, without a shell, so its arguments reach the program
    # as written. Last, so that the fields before it keep their positions for positional callers.
    exec: list[str] = field(default_factory=list)
    # With identities on (the lord refuses them otherwise). calls and grants cannot exceed those of the
    # parent, except that the child may call its parent.
    calls: list[str] = field(default_factory=list)  # whom the child may call: "memory", "registry:describe", "*"
    grants: list[str] = field(default_factory=list)  # "kv" and "spawn"
    event_log_use: str = ""  # required with event_log: "audit" writes it, "rebuild" also reads it back

    def __post_init__(self) -> None:
        # A string is a sequence too: it would go out as an argv of single characters.
        if isinstance(self.exec, (str, bytes)):
            raise TypeError("SpawnSpec.exec must be a list of arguments, not a string; use cmd for a shell command line")
        for what in ("calls", "grants"):
            if isinstance(getattr(self, what), (str, bytes)):
                raise TypeError(f"SpawnSpec.{what} must be a list, not a string")

    def _payload(self) -> dict:
        # Omit empty optional fields for wire parity with the Go/TS json (omitempty).
        p: dict = {"name": self.name}
        if self.cmd:
            p["cmd"] = self.cmd
        if self.exec:
            p["exec"] = list(self.exec)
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
        if self.calls:
            p["calls"] = list(self.calls)
        if self.grants:
            p["grants"] = list(self.grants)
        if self.event_log_use:
            p["event_log_use"] = self.event_log_use
        return p


async def _lord_control(nc: Any, op: str, payload: Any, timeout: float) -> Any:
    # Send a spawn/stop request on the lord's control channel; return the reply payload,
    # or raise RuntimeError with the lord's refusal.
    req = {"v": 1, "id": _next_id(), "kind": "ctl", "op": op, "payload": payload,
           "ts": int(time.time() * 1000)}
    msg = await _request(nc, _lord_ctl_subject(nc), _encode(req), timeout)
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
        # nc may be the ctx.nats of a thrall, whose calls go over another connection when it has the kv grant.
        self._nc = _links_of(nc).bus
        self.app = app
        self._trace = trace

    def with_(self, app: str | None = None, trace: str | None = None) -> "Client":
        """Return a copy of the client with another default app and/or trace, leaving this one
        untouched - e.g. binding a per-request trace to a long-lived client: client.with_(trace=t)."""
        return Client(self._nc, app or self.app, trace or self._trace)

    async def call(self, target: str, op: str, payload: Any = None, timeout: float = 5.0,
                   idempotency_key: str | None = None, app: str | None = None,
                   trace: str | None = None, wait_for_target: float | None = None,
                   on_waiting_for_target: Optional[Callable[[str, float], Any]] = None) -> Any:
        """Synchronous request/reply (GenServer.call). Returns the reply payload; raises a
        CallError when the target answered with an error reply, or the NATS error when no reply
        arrived. app addresses a thrall in another app (aether.<app>.<target>.call).

        The envelope carries the instant this call stops waiting (now + timeout), so a thrall that
        only gets to it later drops it instead of executing a request nobody is waiting for.
        idempotency_key: on an idempotent thrall a retry carrying the same key returns the first
        reply. See AE-077.

        wait_for_target: how many seconds to wait for the target to come up on the bus. While the
        call fails because nobody is subscribed to the target (NoRespondersError), it is sent again
        after a pause (0.1 s, doubling up to 1 s, the last one cut short so that the last attempt is
        made when the wait ends); if that attempt finds no target either, it raises that error, as a
        call without it would have at once. Nothing else is retried - a timeout, an error reply
        from the target (a refusal, overloaded) or any other failure is raised as it happens - so a
        message the target has received is never sent again. Every attempt is a fresh call with
        `timeout`; the wait is on top of it. None, 0 (or NaN) = no wait. From a handler (Ctx.call)
        the wait also ends at the deadline of the message being handled, when it comes first: the
        call gives up as soon as no further attempt fits before it. Mind that the handler waits
        inside the thrall's mailbox, which handles no other message meanwhile, and a drain waits
        for it too. Across a leaf node
        and a hub a missing target may surface as a timeout rather than as no responders; such a
        call is then not retried (the safe direction).

        on_waiting_for_target(target, waited_seconds) is called (and awaited, if it is a coroutine
        function) each time such a call found no target and is about to pause - for an edge that
        wants to tell its user the system is still coming up. What it raises ends the call."""
        return await self._call(target, op, payload, timeout, idempotency_key, app, trace,
                                wait_for_target, on_waiting_for_target, None)

    async def _call(self, target: str, op: str, payload: Any, timeout: float,
                    idempotency_key: str | None, app: str | None, trace: str | None,
                    wait_for_target: float | None,
                    on_waiting_for_target: Optional[Callable[[str, float], Any]],
                    not_after_ms: Optional[float]) -> Any:
        """call, with the wait for the target also ending at not_after_ms: the deadline of the
        message a handler is handling (Ctx.call)."""
        subject = _call_subject(self._nc, app or self.app, target, op)
        call_trace = _or_new_trace(trace or self._trace)  # one trace for every attempt: one operation
        body = payload if payload is not None else {}

        async def attempt() -> Any:
            now_ms = int(time.time() * 1000)
            req = {"v": 1, "id": _next_id(), "trace": call_trace, "kind": "call",
                   "to": target, "op": op, "payload": body, "ts": now_ms}
            if idempotency_key:
                req["idem"] = idempotency_key
            deadline = _deadline_after(now_ms, timeout)
            if deadline is not None:
                req["deadline"] = deadline
            msg = await _request(self._nc, subject, _encode(req), timeout)
            reply = _decode(msg.data)
            if reply.get("status") == "error":
                raise CallError(reply.get("error"))
            return reply.get("payload")

        if wait_for_target is None or not wait_for_target > 0:  # NaN compares false: no wait
            return await attempt()
        return await _call_waiting_for_target(target, wait_for_target, not_after_ms,
                                              on_waiting_for_target, attempt)

    async def cast(self, target: str, op: str, payload: Any = None,
                   idempotency_key: str | None = None, app: str | None = None,
                   trace: str | None = None) -> None:
        """Fire-and-forget (GenServer.cast): it says nothing about whether the target received or
        handled the message. idempotency_key: on an idempotent thrall a duplicate cast with the
        same key is skipped. See AE-077."""
        subject = _cast_subject(self._nc, app or self.app, target, op)
        e = _cast_envelope(_or_new_trace(trace or self._trace), target, op, payload, idempotency_key)
        await self._nc.publish(subject, _encode(e))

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
    # The Ctx passed to init is the thrall's own and may be kept for its whole life, e.g. for a task
    # that init starts: it belongs to no message, so a call or cast through it mints a fresh trace and
    # a wait for a target (wait_for_target) lasts as long as it was asked to. Set its fields (say, a
    # log with more fields) only within init: what init leaves in them is what every handler gets.
    # That goes for a method init wraps, too, but the original belongs to the Ctx from init: what the
    # wrapper sends through it has a fresh trace, not the message's.
    #
    # A handler gets a Ctx of its own for the one message it handles, and no later message changes
    # it. Work that the handler leaves running may keep it to carry on the message's trace, but a wait
    # for a target through it still ends at that message's deadline. Work that does not belong to the
    # message uses the Ctx from init, or a Client.
    #
    # WE DO NOT HIDE NATS BEHIND THE THRALL - full access to JetStream, KV, its own subjects.
    nats: Any
    name: str
    app: str
    # Structured logger pre-tagged with app and name, configured from the logging env the
    # lord injected - handlers should log through it.
    log: Any = None
    # trace is the correlation id of the message being handled, empty on the Ctx from init;
    # ctx.call/ctx.cast propagate it to downstream messages so one operation can be followed across
    # processes.
    trace: str = ""
    # msg_id is the id of the message being handled (the envelope's id), empty on the Ctx from init.
    # Unlike trace (which spans a whole operation), it is unique per message, so a handler can pass
    # it as append's dedup_key to make a redelivered command idempotent - see the command-key pattern.
    msg_id: str = ""
    # singleton_epoch is this thrall's fencing epoch when it is a singleton (0 otherwise), constant
    # for the process lifetime. Singleton fencing only bounds liveness overlap, not write access;
    # for strict single-writer against an external resource, send this epoch with every write and
    # have the resource reject a lower one - the write-side fencing token pattern (DESIGN §14).
    singleton_epoch: int = 0
    # caller is who sent the message being handled, as the bus enforced it: caller.is_("runner"),
    # caller.name, caller.operator, or str(caller) for a log. It is unknown on the Ctx from init, for a
    # timer of the thrall's own, and whenever identities are off; never is it a name the sender merely
    # claimed. The limit is in the manifest: a thrall granted spawn runs any command, so it could get to
    # the key of another and send under its name.
    caller: Identity = UNKNOWN_CALLER
    # _deadline is the instant (Unix ms) the sender of the message being handled stops waiting for
    # it: the deadline of a call, None for anything else (a cast, a timer, an event, the Ctx from
    # init). It bounds how long ctx.call may wait for a target to come up (wait_for_target). Mirrors
    # the Go SDK's unexported field.
    _deadline: Optional[float] = field(default=None, repr=False)

    def _for_message(self, trace: Optional[str], msg_id: Optional[str] = None,
                     deadline: Optional[float] = None, caller: Identity = UNKNOWN_CALLER) -> "Ctx":
        """The Ctx for the handler of one message: a copy carrying the message's trace (a fresh one
        when it has none), its id, its deadline and who sent it. The copy is what keeps messages apart from each
        other and from the Ctx that init may have kept. It takes along attributes init added."""
        ctx = copy.copy(self)
        ctx.trace = _or_new_trace(trace or "")
        ctx.msg_id = msg_id or ""
        ctx._deadline = deadline
        ctx.caller = caller
        return ctx

    def _client(self) -> Client:
        """This thrall's view of the ether: its connection and app, carrying the trace of the
        message the Ctx belongs to (none, on the Ctx from init)."""
        return Client(_links_of(self.nats).bus, self.app, self.trace)

    async def call(self, target: str, op: str, payload: Any = None, timeout: float = 5.0,
                   idempotency_key: str | None = None, app: str | None = None,
                   trace: str | None = None, wait_for_target: float | None = None,
                   on_waiting_for_target: Optional[Callable[[str, float], Any]] = None) -> Any:
        """Trace-propagating request/reply to another thrall (GenServer.call): through a handler's Ctx
        the downstream message carries the trace of the message being handled (or trace, when given),
        and with wait_for_target the wait also ends at that message's deadline. Through the Ctx from
        init it has a fresh trace and the wait its full length. app addresses a thrall in another app.
        See Client.call for what it returns and raises."""
        return await self._client()._call(target, op, payload, timeout, idempotency_key, app, trace,
                                          wait_for_target, on_waiting_for_target, self._deadline)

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
        js = _jetstream(_links_of(self.nats).bus)
        headers = {_DEDUP_HEADER: dedup_key} if dedup_key else None
        ack = await js.publish(_sub_evt(self.app, self.name), _encode(event), headers=headers)
        if reject_duplicate and ack.duplicate:
            raise DuplicateAppend(dedup_key or "")

    async def start_child(self, spec: SpawnSpec, timeout: float = 5.0) -> str:
        # Ask the lord to spawn a new thrall at runtime - a child not in the manifest.
        # The lord supervises it one_for_one, outside any group strategy. Returns its name.
        reply = await _lord_control(_links_of(self.nats).bus, "spawn", spec._payload(), timeout)
        return reply["name"]

    async def stop_child(self, name: str, timeout: float = 5.0) -> None:
        # Ask the lord to drain and stop a dynamic child started via start_child.
        await _lord_control(_links_of(self.nats).bus, "stop", {"name": name}, timeout)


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

    Every call and cast goes through the thrall's bounded mailbox: admitted while it fits, else a
    call is answered "overloaded" and a cast dropped (see _Mailbox). How many call handlers may run
    at once is a property of the definition. Normally it is 1 - the GenServer every thrall is, one
    worker taking the admitted messages in arrival order. A web thrall defined with a serve handler
    runs above that: its calls go from the mailbox to a _CallPool, and the state init returned
    becomes a value shared by every handler that the runtime never replaces (a handler's returned
    state is ignored, which is why the only way in is a handler shape that has none)."""
    url = os.environ.get("AETHER_NATS_URL")
    app = os.environ.get("AETHER_APP")
    env_name = os.environ.get("AETHER_NAME", "")
    if not url or not app:
        raise RuntimeError("missing AETHER_NATS_URL / AETHER_APP - a thrall is started via `aether up`")
    name = defn.name or env_name
    if defn.init is None:
        raise RuntimeError(f"thrall {name}: init is required")
    durable = os.environ.get("AETHER_DURABLE") == "1"

    log = new_logger(component="thrall", app=app, name=name)
    mailbox = _Mailbox(_MailboxLimits.from_env(), log)
    links = await _connect(url, name, _nats_error_cb(mailbox))
    nc = links.bus
    ctx = Ctx(nats=links.app, name=name, app=app, log=log, singleton_epoch=(_fence_config_from_env() or {}).get("epoch", 0))
    state = await _maybe(defn.init(ctx))

    stop = asyncio.Event()
    lock = asyncio.Lock()  # serialized mailbox: 1 handler changes state at a time
    queue = _MailboxQueue(mailbox, log)  # the admitted messages, in arrival order, for that one handler
    gate = _DeadlineGate(mailbox, ctx.log)  # turns away calls whose caller has stopped waiting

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
        await _publish_heartbeat(nc, name, mailbox, describe)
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
            # final heartbeat (carrying the reason) before the process exits. A reply that
            # cannot be sent does not stop the crash: the caller times out instead.
            try:
                await respond(msg, e, _err_reply(e, ERR_ESCALATED, ex.reason))
            except Exception as rex:  # noqa: BLE001
                ctx.log.warn("answering an escalated call failed", op=e.get("op"), err=repr(rex))
            _set_last_error(f"escalated: {ex.reason}")
            await _self_terminate(dying_breath, ctx.log, "handler escalated - self-terminating for restart",
                                  op=e.get("op"), reason=ex.reason)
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
            mailbox.panicked()
            ctx.log.error("handler failed - the request is answered with a failure, the thrall carries on",
                          op=e.get("op"), trace=trace, err=repr(ex),
                          stack="".join(traceback.format_exception(type(ex), ex, ex.__traceback__)))
            await respond(msg, e, _ok_reply(e, defn._failure_reply()))
            return
        await respond(msg, e, _err_reply(e, ERR_HANDLER, str(ex)))

    async def process_call(e: dict, msg, letter: _Letter) -> None:
        nonlocal state
        ran = False
        try:
            async with lock:
                expired = gate.drop(e)
                if expired is not None:
                    await respond(msg, e, expired)
                    return
                mailbox.started()
                ran = True
                msg_ctx = ctx._for_message(e.get("trace"), e.get("id"), _call_deadline(e), letter.caller)
                ctx.log.debug("handling call", op=e.get("op"), trace=msg_ctx.trace)
                handler = defn.handle_call.get(e.get("op"))
                if handler is None:
                    await respond(msg, e, _err_reply(e, ERR_UNKNOWN_OP, f"unknown call op: {e.get('op')}"))
                    return
                dkey = _scope_key(letter.caller, _dedup_key(e)) if dedup is not None else ""  # empty -> not deduped
                if dkey:
                    cached, seen = dedup.get(dkey)
                    if seen:
                        # A duplicate call: return the first reply instead of re-running the handler.
                        await respond(msg, e, _ok_reply(e, cached))
                        return
                # Only the handler is guarded: a reply that cannot be sent is not the handler
                # failing, and must not be answered (or counted) as if it were.
                try:
                    reply, next_state = await _maybe(handler(e.get("payload"), state, msg_ctx))
                except Exception as ex:  # noqa: BLE001
                    await answer_failed_call(msg, e, msg_ctx.trace, ex)
                    return
                state = next_state
                if dkey:
                    dedup.put(dkey, reply)  # cache only a successful reply
                await respond(msg, e, _ok_reply(e, reply))
        finally:
            if ran:
                mailbox.finish(letter)
            else:  # dropped past its deadline, or cancelled while it waited for the lock
                mailbox.release(letter)

    # A concurrent web thrall hands its admitted calls from the mailbox to a pool, which runs up to
    # concurrency handlers at once over the state init returned. That state is captured here and
    # never reassigned, so the handlers share it. Idempotency dedup belongs to the serialized mailbox
    # and is not consulted here (def_web never asks for it).
    pool = _CallPool(concurrency, gate, mailbox, ctx.log) if concurrency > 1 else None
    shared = state

    def pooled_call(e: dict, msg, letter: _Letter) -> None:
        async def handle() -> None:
            req_ctx = ctx._for_message(e.get("trace"), e.get("id"), _call_deadline(e), letter.caller)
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

        pool.submit(e, lambda reply: respond(msg, e, reply), handle, letter)

    def on_call(e: dict, msg, letter: _Letter) -> None:
        """Where an admitted call goes: the pool (which serves it on its own task) or the queue."""
        if pool is not None:
            pooled_call(e, msg, letter)
        else:
            queue.put(lambda: process_call(e, msg, letter))

    def on_cast(e: dict, letter: _Letter) -> None:
        queue.put(lambda: process_cast(e, letter))

    # ack_durable acknowledges the source JetStream message (durable cast); None for a
    # non-durable core cast, which needs no ack. On escalation the poison cast is acked before
    # the crash, so it is not redelivered into a loop after the restart.
    async def process_cast(e: dict, letter: _Letter, ack_durable: Optional[Callable[[], Any]] = None) -> None:
        nonlocal state
        ran = False
        try:
            async with lock:
                mailbox.started()
                ran = True
                msg_ctx = ctx._for_message(e.get("trace"), e.get("id"), caller=letter.caller)  # no deadline: nobody waits for a cast
                ctx.log.debug("handling cast", op=e.get("op"), trace=msg_ctx.trace)
                handler = defn.handle_cast.get(e.get("op"))
                if handler is not None:
                    dkey = _scope_key(letter.caller, _dedup_key(e)) if dedup is not None else ""  # empty -> not deduped
                    if dkey:
                        _, seen = dedup.get(dkey)
                        if seen:
                            return  # already processed; a durable cast is acked by the consume loop
                    try:
                        state = await _maybe(handler(e.get("payload"), state, msg_ctx))
                        if dkey:
                            dedup.put(dkey, None)  # mark processed only after success
                    except Escalate as esc:
                        # Ack the poison cast before crashing so JetStream does not redeliver it
                        # into a crash loop; a non-durable cast (ack_durable None) is dropped. The
                        # ack never raises: one that fails is logged and the crash goes on.
                        if ack_durable is not None:
                            await ack_durable()
                        _set_last_error(f"escalated: {esc.reason}")
                        # The dying breath lets the lord record the reason before the process dies.
                        await _self_terminate(dying_breath, ctx.log,
                                              "cast handler escalated - self-terminating for restart",
                                              op=e.get("op"), reason=esc.reason)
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
                mailbox.finish(letter)
            else:  # cancelled while it waited for the lock
                mailbox.release(letter)

    tasks: list[asyncio.Task] = [asyncio.create_task(queue.run())]
    inbound: list = []  # the core subscriptions messages are read from; a drain closes them first
    consumer: Optional[asyncio.Task] = None  # the durable consumer's task; a drain waits for it

    if durable:
        # Durable: call/info over core, cast via a durable JetStream consumer.
        call_sub = await _subscribe_mailbox(nc, _receive_subject(nc, _sub_call(app, name)), mailbox)
        info_sub = await nc.subscribe(_sub_info(app, name))
        inbound += [call_sub, info_sub]

        async def info_loop() -> None:
            async for _msg in info_sub.messages:
                pass  # TODO handle_info

        consumer = asyncio.create_task(_DurableConsumer(links.storage, app, name, mailbox, log, process_cast).run())
        tasks.append(asyncio.create_task(_read_mailbox(call_sub, mailbox, log, on_call, on_cast, nc in _owners)))
        tasks.append(asyncio.create_task(info_loop()))
        tasks.append(consumer)
    else:
        # Non-durable: a single wildcard subscription (call/cast/info) -> FIFO.
        data_sub = await _subscribe_mailbox(nc, _receive_subject(nc, _sub_data(app, name)), mailbox)
        inbound.append(data_sub)
        tasks.append(asyncio.create_task(_read_mailbox(data_sub, mailbox, log, on_call, on_cast, nc in _owners)))

    # ctl: controlled shutdown from the lord (drain / shutdown)
    ctl_sub = await nc.subscribe(_sub_ctl(name))

    async def ctl_loop() -> None:
        async for msg in ctl_sub.messages:
            order = _stop_order(msg.data)
            if order:
                # Stop reading first, as the Go SDK does: with the mailbox closed and the
                # subscriptions gone nothing new is taken (a caller is told at once that nobody is
                # listening, instead of waiting for a reply that will not come). Then finish all the
                # mailbox admitted - the queued messages, the durable cast in hand (the rest of its
                # batch is left for redelivery), the pooled calls that are running or waiting for a
                # slot, then the handler holding the lock - and flush the replies and acks before
                # the connection goes.
                mailbox.close()
                for sub in inbound:
                    await sub.unsubscribe()
                await queue.join()
                if consumer is not None:
                    await asyncio.wait((consumer,))
                if pool is not None:
                    await pool.drain()
                async with lock:
                    if defn.terminate:
                        defn.terminate(order, state)
                await nc.flush()
                stop.set()
                return

    async def heartbeat() -> None:
        interval = _heartbeat_interval()  # lord-configured interval (default 2.0s)
        while not stop.is_set():
            await _publish_heartbeat(nc, name, mailbox, describe)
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
    await links.drain()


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
#   - ctx is this request's own (its trace and msg_id are the request's); do not share it with
#     another request, and keep it only for work that is part of this one (see Ctx).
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
    delivered as an event into the same lock via a generation-guarded timer. The machine's mailbox
    accounts for every event from the moment it is admitted until it has been handled."""

    def __init__(self, defn: FSM, ctx: "Ctx", data: Any, log: Any, mailbox: Optional[_Mailbox] = None):
        self.defn = defn
        self.ctx = ctx
        self.log = log
        self.cur = defn.initial
        self.data = data
        self.mailbox = mailbox if mailbox is not None else _Mailbox(_MailboxLimits(), log)
        self._lock = asyncio.Lock()
        self._gate = _DeadlineGate(self.mailbox, log)  # turns away calls whose caller stopped waiting
        self._timeout_gen = 0
        self._timer = None

    def state(self) -> str:
        return self.cur

    def snapshot(self) -> dict:
        return self.mailbox.snapshot()

    async def send(self, ev: Event, req=None, respond=None, letter: Optional[_Letter] = None,
                   gen=None) -> None:
        """Handle one event. letter is the event as the mailbox admitted it; an event that did not
        come through admission (a state timeout, the machine's own) is entered into the mailbox
        here, since nothing may refuse it."""
        if letter is None:
            letter = self.mailbox.enter()
        ran = False
        try:
            async with self._lock:
                if ev.kind == "call" and req is not None and respond is not None:
                    expired = self._gate.drop(req)
                    if expired is not None:
                        respond(expired)  # a call whose caller has given up never becomes an event
                        return
                self.mailbox.started()
                ran = True
                if gen is not None and gen != self._timeout_gen:
                    return  # superseded timeout
                await self._dispatch(ev, req, respond, letter.caller)
        finally:
            if ran:
                self.mailbox.finish(letter)
            else:  # dropped past its deadline, or cancelled while it waited for the lock
                self.mailbox.release(letter)

    async def _dispatch(self, ev: Event, req, respond, caller: Identity) -> None:
        envelope = req or {}
        ctx = self.ctx._for_message(
            None if ev.kind == "timeout" else envelope.get("trace"),
            envelope.get("id"),
            # Only a call has a caller waiting for it; a cast and a timeout event have none.
            _call_deadline(envelope) if ev.kind == "call" else None,
            caller,
        )
        self.log.debug("fsm event", state=self.cur, op=ev.op, kind=ev.kind, trace=ctx.trace)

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
            out = await _maybe(r.fn(ev, self.data, ctx))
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
            lambda: asyncio.create_task(self.send(Event(op=op, payload={}, kind="timeout"), gen=gen)),
        )

    def arm_initial(self):
        """Arm the initial state's timeout. Called once from within the running loop."""
        self._arm(self.defn.states.get(self.cur, State(on={})).timeout)

    def stop(self):
        self._timeout_gen += 1
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None

    async def quiesce(self) -> None:
        """Disarm the state timeout and return once the event being handled, if any, is done: from
        here on the machine's state and data stay as they are."""
        self.stop()
        async with self._lock:
            pass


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

    log = new_logger(component="thrall", app=app, name=name)
    mailbox = _Mailbox(_MailboxLimits.from_env(), log)
    links = await _connect(url, name, _nats_error_cb(mailbox))
    nc = links.bus
    ctx = Ctx(nats=links.app, name=name, app=app, log=log, singleton_epoch=(_fence_config_from_env() or {}).get("epoch", 0))
    data = await _maybe(defn.init(ctx))
    m = _Machine(defn, ctx, data, log, mailbox)
    m.arm_initial()

    stop = asyncio.Event()
    queue = _MailboxQueue(mailbox, log)  # the admitted events, in arrival order, for the machine

    async def handle_call(e: dict, msg, letter: _Letter) -> None:
        box: dict = {}
        await m.send(Event(op=e.get("op"), payload=e.get("payload"), kind="call"), e,
                     lambda reply: box.__setitem__("r", reply), letter)
        if "r" in box:
            await msg.respond(_encode(box["r"]))

    async def handle_cast(e: dict, letter: _Letter) -> None:
        await m.send(Event(op=e.get("op"), payload=e.get("payload"), kind="cast"), e, None, letter)

    def on_call(e: dict, msg, letter: _Letter) -> None:
        queue.put(lambda: handle_call(e, msg, letter))

    def on_cast(e: dict, letter: _Letter) -> None:
        queue.put(lambda: handle_cast(e, letter))

    async def durable_cast(e: dict, letter: _Letter, _ack_sync: Callable[[], Any]) -> None:
        # A reaction cannot escalate (the machine contains every failure), so the cast is always
        # acked by the consumer once the event has been handled.
        await handle_cast(e, letter)

    tasks: list[asyncio.Task] = [asyncio.create_task(queue.run())]
    inbound: list = []  # the core subscriptions events are read from; a drain closes them first
    consumer: Optional[asyncio.Task] = None  # the durable consumer's task; a drain waits for it

    if durable:
        call_sub = await _subscribe_mailbox(nc, _receive_subject(nc, _sub_call(app, name)), mailbox)
        info_sub = await nc.subscribe(_sub_info(app, name))
        inbound += [call_sub, info_sub]

        async def info_loop() -> None:
            async for _msg in info_sub.messages:
                pass  # info is out-of-band; not an FSM event yet

        consumer = asyncio.create_task(_DurableConsumer(links.storage, app, name, mailbox, log, durable_cast).run())
        tasks.append(asyncio.create_task(_read_mailbox(call_sub, mailbox, log, on_call, on_cast, nc in _owners)))
        tasks.append(asyncio.create_task(info_loop()))
        tasks.append(consumer)
    else:
        data_sub = await _subscribe_mailbox(nc, _receive_subject(nc, _sub_data(app, name)), mailbox)
        inbound.append(data_sub)
        tasks.append(asyncio.create_task(_read_mailbox(data_sub, mailbox, log, on_call, on_cast, nc in _owners)))

    ctl_sub = await nc.subscribe(_sub_ctl(name))

    async def ctl_loop() -> None:
        async for msg in ctl_sub.messages:
            order = _stop_order(msg.data)
            if order:
                # As start does: stop taking events in, handle every event already admitted (of a
                # durable batch, the event in hand), then let the machine settle before terminate
                # sees its final state.
                mailbox.close()
                for sub in inbound:
                    await sub.unsubscribe()
                await queue.join()
                if consumer is not None:
                    await asyncio.wait((consumer,))
                await m.quiesce()
                if defn.terminate:
                    defn.terminate(order, m.state(), m.data)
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
    await links.drain()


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
    state to itself. The bus's mailbox accounts for every event from the moment it is admitted until
    every handler has seen it."""

    def __init__(self, defn: EventManager, ctx: "Ctx", states: dict, log: Any,
                 mailbox: Optional[_Mailbox] = None):
        self.defn = defn
        self.ctx = ctx
        self.log = log
        self.states = states  # name -> state
        self.mailbox = mailbox if mailbox is not None else _Mailbox(_MailboxLimits(), log)
        self._lock = asyncio.Lock()

    def snapshot(self) -> dict:
        return self.mailbox.snapshot()

    async def send(self, ev: Event, trace: str = "", letter: Optional[_Letter] = None) -> None:
        """Dispatch one event to every handler. letter is the event as the mailbox admitted it; one
        sent without admission is entered into the mailbox here."""
        if letter is None:
            letter = self.mailbox.enter()
        ran = False
        try:
            async with self._lock:
                self.mailbox.started()
                ran = True
                await self._dispatch(ev, trace, letter.caller)
        finally:
            if ran:
                self.mailbox.finish(letter)
            else:  # cancelled while it waited for the lock
                self.mailbox.release(letter)

    async def _dispatch(self, ev: Event, trace: str, caller: Identity) -> None:
        # One Ctx per event, shared by its handlers. An event is a notification, not a command, so it
        # carries no message id, and it is a cast, so nobody waits for it.
        ctx = self.ctx._for_message(trace, caller=caller)
        self.log.debug("event", op=ev.op, handlers=len(self.defn.handlers), trace=ctx.trace)
        for hname, h in self.defn.handlers.items():
            try:
                # On success the handler's state advances; a raise leaves it unchanged and is
                # isolated so the remaining handlers still process the event.
                self.states[hname] = await _maybe(h.handle_event(ev, self.states.get(hname), ctx))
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

    log = new_logger(component="thrall", app=app, name=name)
    mailbox = _Mailbox(_MailboxLimits.from_env(), log)
    links = await _connect(url, name, _nats_error_cb(mailbox))
    nc = links.bus
    ctx = Ctx(nats=links.app, name=name, app=app, log=log, singleton_epoch=(_fence_config_from_env() or {}).get("epoch", 0))
    states: dict = {}
    for hname, h in defn.handlers.items():
        states[hname] = await _maybe(h.init(ctx)) if h.init is not None else None
    bus = _EventBus(defn, ctx, states, log, mailbox)

    stop = asyncio.Event()
    queue = _MailboxQueue(mailbox, log)  # the admitted events, in arrival order, for the handlers

    def on_cast(e: dict, letter: _Letter) -> None:
        queue.put(lambda: bus.send(Event(op=e.get("op"), payload=e.get("payload"), kind="cast"),
                                   e.get("trace") or "", letter))

    async def refuse_call(e: dict, msg, letter: _Letter) -> None:
        # v1 events are async: a call is answered with an error rather than a silent timeout. It
        # runs no handler, so it leaves the mailbox without counting as processed.
        try:
            await msg.respond(_encode(_err_reply(e, "events_async", "event manager is async: use cast, not call")))
        finally:
            mailbox.release(letter)

    def on_call(e: dict, msg, letter: _Letter) -> None:
        # Admitted like any message (a full mailbox answers "overloaded" instead) and answered when
        # its turn comes, as the Go and TS SDKs do.
        queue.put(lambda: refuse_call(e, msg, letter))

    async def durable_cast(e: dict, letter: _Letter, _ack_sync: Callable[[], Any]) -> None:
        # A handler cannot escalate (the bus contains every failure), so the cast is always acked by
        # the consumer once every handler has seen the event.
        await bus.send(Event(op=e.get("op"), payload=e.get("payload"), kind="cast"), e.get("trace") or "", letter)

    tasks: list[asyncio.Task] = [asyncio.create_task(queue.run())]
    inbound: list = []  # the core subscriptions events are read from; a drain closes them first
    consumer: Optional[asyncio.Task] = None  # the durable consumer's task; a drain waits for it

    if durable:
        call_sub = await _subscribe_mailbox(nc, _receive_subject(nc, _sub_call(app, name)), mailbox)
        info_sub = await nc.subscribe(_sub_info(app, name))
        inbound += [call_sub, info_sub]

        async def info_loop() -> None:
            async for _msg in info_sub.messages:
                pass  # info is out-of-band; not an event yet

        consumer = asyncio.create_task(_DurableConsumer(links.storage, app, name, mailbox, log, durable_cast).run())
        tasks.append(asyncio.create_task(_read_mailbox(call_sub, mailbox, log, on_call, on_cast, nc in _owners)))
        tasks.append(asyncio.create_task(info_loop()))
        tasks.append(consumer)
    else:
        data_sub = await _subscribe_mailbox(nc, _receive_subject(nc, _sub_data(app, name)), mailbox)
        inbound.append(data_sub)
        tasks.append(asyncio.create_task(_read_mailbox(data_sub, mailbox, log, on_call, on_cast, nc in _owners)))

    ctl_sub = await nc.subscribe(_sub_ctl(name))

    async def ctl_loop() -> None:
        async for msg in ctl_sub.messages:
            order = _stop_order(msg.data)
            if order:
                # As start does: stop taking events in and let every handler see each event already
                # admitted (of a durable batch, the event in hand) before terminate.
                mailbox.close()
                for sub in inbound:
                    await sub.unsubscribe()
                await queue.join()
                if consumer is not None:
                    await asyncio.wait((consumer,))
                if defn.terminate:
                    defn.terminate(order)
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
    await links.drain()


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
    replay is complete. Otherwise, when events got lost on the way because the connection broke, or
    when reading fails, rebuild raises ReplayIncomplete rather than returning partial state."""
    return await _replay_event_log(ctx, initial, fold, _REPLAY_FETCH_TIMEOUT)


async def _replay_event_log(ctx: "Ctx", initial: Any, fold: Callable, fetch_timeout: float) -> Any:
    """rebuild with the fetch timeout as a parameter, so tests of a stalled or cut-short replay
    need not sit out the production wait."""
    links = _links_of(ctx.nats)
    own = _owners.get(links.bus)
    if own is not None:
        own.check_replay()
    if links.storage is None:
        raise NoStorageError
    stream = _stream_evt(ctx.app, ctx.name)
    if own is not None:
        return await _replay_directly(links.storage, stream, initial, fold, fetch_timeout)
    last = await _end_of_log(links.storage, stream)
    if last == 0:
        return initial

    js = links.storage.jetstream()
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
    events: Optional[_Puller] = None
    try:
        consumer = await psub.consumer_info()
        # The log emptied between the stream info and the consumer (purged or deleted meanwhile).
        if _replay_drained(consumer, 0):
            return initial
        events = await _Puller(links.storage, stream, consumer.name).open()
        state = initial
        seq = 0  # stream sequence of the last folded event
        delivered = 0  # consumer (delivery) sequence of the last folded event
        while True:
            try:
                msgs = await events.fetch(_REPLAY_BATCH, fetch_timeout)
            except Exception as ex:  # noqa: BLE001  (deleted consumer, lost connection)
                raise ReplayIncomplete(stream, seq, last, f"fetch: {ex!r}") from ex
            if not msgs:
                # Nothing arrived in time. A log purged, or whose remaining tail was deleted,
                # during the replay has nothing left to deliver, although the num_pending of the
                # events already fetched still counted the removed ones: the consumer knows.
                waited = f"no event for {fetch_timeout} s"
                try:
                    consumer = await psub.consumer_info()
                except Exception as ex:  # noqa: BLE001  (consumer gone, lost connection)
                    raise ReplayIncomplete(
                        stream, seq, last, f"{waited}, and the replay consumer could not be checked: {ex!r}"
                    ) from ex
                if _replay_drained(consumer, delivered):
                    return state
                lost = consumer.delivered.consumer_seq - delivered
                raise ReplayIncomplete(
                    stream, seq, last,
                    f"{waited}, with {consumer.num_pending} events still to deliver and {lost} that did not arrive")
            for msg in msgs:
                meta = msg.metadata
                # The consumer numbers what it delivers, and delivers nothing twice (it expects no acks).
                # An event that got lost on the way, as when the connection broke, never comes.
                if meta.sequence.consumer != delivered + 1:
                    raise ReplayIncomplete(
                        stream, seq, last, f"{meta.sequence.consumer - delivered - 1} delivered events did not arrive")
                state = await _maybe(fold(json.loads(msg.data), state))
                seq, delivered = meta.sequence.stream, meta.sequence.consumer
                # num_pending counts only events still stored after this one, so a deleted tail
                # ends the replay here rather than at `last`, which will never be delivered.
                if seq >= last or meta.num_pending == 0:
                    return state
    finally:
        # Stop receiving; the server deletes the ephemeral consumer once it has been inactive
        # for _REPLAY_INACTIVE_THRESHOLD.
        if events is not None:
            await events.close()
        with contextlib.suppress(nats.errors.Error):  # as in close: the outcome of the replay counts
            await psub.unsubscribe()


def _replay_drained(consumer: ConsumerInfo, delivered: int) -> bool:
    """Whether the replay consumer has nothing left to deliver and has delivered nothing beyond
    the event with consumer sequence `delivered`, the last one folded (0 before the first). The
    second condition keeps an event that reached the client after its fetch gave up, and so was
    never folded, from passing the replay off as complete."""
    return consumer.num_pending == 0 and consumer.delivered.consumer_seq == delivered


async def _end_of_log(nc: Any, stream: str) -> int:
    """The sequence of the last event, or 0 when there is nothing to replay: an empty log, or one whose
    retention has purged every message."""
    try:
        state = (await _jetstream(nc).stream_info(stream)).state
    except Exception as ex:  # noqa: BLE001
        raise RuntimeError(f"event log stream {stream} (is event_log enabled?): {ex}") from ex
    return state.last_seq if state.messages else 0


# What the server says in the status of an answer to a direct read that carries no event.
_STATUS_NO_MORE = "204"  # the end of a batch
_STATUS_NO_EVENTS = "404"  # nothing at the asked sequence or after it


async def _replay_directly(nc: Any, stream: str, initial: Any, fold: Callable, idle_timeout: float) -> Any:
    """The replay of a thrall with an identity. It asks for the events from a sequence on: it may not
    create a consumer (see _DurableConsumer._attach). Nothing is kept on the server, so it does not matter
    how long the thrall takes over an event. Mirrors the Go SDK's replay.go."""
    last = await _end_of_log(nc, stream)
    if last == 0:
        return initial

    state = initial
    seq = 0  # stream sequence of the last folded event
    try:
        # No more than one batch is on the way, so the requests are the limit of what waits in the inbox.
        answers = await _Inbox(nc).open()
    except Exception as ex:  # noqa: BLE001
        raise ReplayIncomplete(stream, seq, last, f"fetch: {ex!r}") from ex
    try:
        while True:
            request = {"seq": seq + 1, "batch": _REPLAY_BATCH, "max_bytes": _PULL_MAX_BYTES}
            try:
                await nc.publish(f"{_STATE_API}.DIRECT.GET.{stream}", json.dumps(request).encode(),
                                 reply=answers.prefix + "replay")
            except Exception as ex:  # noqa: BLE001  (lost connection)
                raise ReplayIncomplete(stream, seq, last, f"fetch: {ex!r}") from ex
            previous = 0  # the event before this one in the batch, 0 for the first
            while True:
                m = await answers.next(time.monotonic() + idle_timeout)
                if m is None:
                    raise ReplayIncomplete(stream, seq, last, f"no event for {idle_timeout} s")
                headers = m.headers or {}
                is_event = "Nats-Sequence" in headers
                status = headers.get("Status")
                if not is_event:
                    if status == _STATUS_NO_EVENTS:
                        return state  # the rest was deleted meanwhile
                    if status != _STATUS_NO_MORE:
                        raise ReplayIncomplete(stream, seq, last, "the server refused to read: "
                                               f"{status} {headers.get('Description', '')}".rstrip())
                # Each answer names the one before it, so an event lost on the way does not go unnoticed.
                before = headers.get("Nats-Last-Sequence")
                if before != str(previous):
                    raise ReplayIncomplete(stream, seq, last, f"event {before} did not arrive")
                if not is_event:
                    if headers.get("Nats-Num-Pending") == "0":
                        return state
                    break
                state = await _maybe(fold(json.loads(m.data), state))
                seq = previous = int(headers["Nats-Sequence"])
                if seq >= last:
                    return state
    finally:
        await answers.close()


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

    links = await _connect(url, name)
    nc = links.bus
    ctx = Ctx(nats=links.app, name=name, app=app, log=new_logger(component="thrall", app=app, name=name), singleton_epoch=(_fence_config_from_env() or {}).get("epoch", 0))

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

    # An edge has no mailbox, so it reports zero self-metrics on each heartbeat.
    stats = _NoMailbox()

    ctl_sub = await nc.subscribe(_sub_ctl(name))

    async def ctl_loop() -> None:
        # Controlled shutdown from the lord. Unlike the other behaviours (which stop their mailbox and
        # terminate), the edge only signals stop and drains gracefully below.
        async for msg in ctl_sub.messages:
            order = _stop_order(msg.data)
            if order:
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
        await links.drain()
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
        await links.drain()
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
    await links.drain()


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
        self._nc = _links_of(ctx.nats).bus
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
