"""Tests of the bounded mailbox in the Python SDK.

The unit part drives the mailbox, its queue and its reader by hand, with no bus. The end-to-end
part runs real thralls (GenServer, web pool, FSM, event manager) in this test's event loop on a real
nats-server, so a handler can be held on an asyncio.Event instead of a timer, and the memory test
runs the cross-language peer as a separate process and reads its own memory. The end-to-end part
spawns `nats-server` if present and skips otherwise; CI installs it.

Run: uv run --with nats-py -m unittest mailbox_test   (from sdk/python)
"""

import asyncio
import contextlib
import json
import os
import random
import shutil
import signal
import socket
import subprocess
import sys
import time
import unittest
from collections import deque

import nats
from nats.errors import NoRespondersError, OutboundBufferLimitError, SlowConsumerError, TimeoutError as NatsTimeoutError

import aether

NATS_SERVER = shutil.which("nats-server")
PEER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "mailbox_memory_peer.py")
APP = "mb"
MiB = 1024 * 1024


def _logger(lines):
    return aether.Logger(base={"component": "test"}, level=10, fmt="json", write=lines.append)


def _mailbox(max=aether.DEFAULT_MAILBOX_MAX, max_bytes=aether.DEFAULT_MAILBOX_MAX_BYTES, lines=None):
    return aether._Mailbox(aether._MailboxLimits(max, max_bytes), _logger([] if lines is None else lines))


@contextlib.contextmanager
def _env(values):
    """Set (or, for None, unset) environment variables for the duration of the block."""
    saved = {k: os.environ.get(k) for k in values}
    for k, v in values.items():
        if v is None:
            os.environ.pop(k, None)
        else:
            os.environ[k] = v
    try:
        yield
    finally:
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


class _Feed:
    """Stands in for a library subscription the mailbox is fed from."""

    def __init__(self, pending=0):
        self.pending_msgs = pending


class MailboxLimitsTest(unittest.TestCase):
    def test_limits_from_env(self):
        keys = (aether._ENV_MAILBOX_MAX, aether._ENV_MAILBOX_MAX_BYTES)
        with _env({k: None for k in keys}):
            self.assertEqual(aether._MailboxLimits.from_env(), aether._MailboxLimits(10_000, 64 * MiB))
        with _env({aether._ENV_MAILBOX_MAX: "50", aether._ENV_MAILBOX_MAX_BYTES: str(MiB)}):
            self.assertEqual(aether._MailboxLimits.from_env(), aether._MailboxLimits(50, MiB))
        with _env({aether._ENV_MAILBOX_MAX: "007", aether._ENV_MAILBOX_MAX_BYTES: str(2 ** 63 - 1)}):
            self.assertEqual(aether._MailboxLimits.from_env(), aether._MailboxLimits(7, 2 ** 63 - 1))

    def test_a_value_that_is_not_a_positive_integer_means_the_default(self):
        # Only plain ASCII decimal digits count: no sign, no spaces, no other script's digits
        # (Arabic-Indic five, superscript two), nothing past int64.
        for value in ("", "0", "-5", "+5", " 5", "5 ", "abc", "1.5", "1e3", "12abc", "1_000",
                      "٥", "²", str(2 ** 63), "99999999999999999999"):
            with self.subTest(value=value), _env({aether._ENV_MAILBOX_MAX: value,
                                                  aether._ENV_MAILBOX_MAX_BYTES: value}):
                self.assertEqual(aether._MailboxLimits.from_env(),
                                 aether._MailboxLimits(aether.DEFAULT_MAILBOX_MAX, aether.DEFAULT_MAILBOX_MAX_BYTES))


class LibraryLimitsTest(unittest.TestCase):
    def test_the_library_holds_a_burst_and_one_largest_message_beyond_the_mailbox(self):
        self.assertEqual(aether._library_pending_limits(aether._MailboxLimits(50, MiB), MiB),
                         (512 * 1024, 2 * MiB + 1))
        self.assertEqual(aether._library_pending_limits(aether._MailboxLimits(10 ** 6, 64 * MiB), MiB),
                         (10 ** 6, 65 * MiB + 1))
        self.assertEqual(aether._library_pending_limits(aether._MailboxLimits(1, 2 ** 63 - 1), MiB),
                         (512 * 1024, 2 ** 63 - 1))  # saturated


class MailboxAdmissionTest(unittest.TestCase):
    def test_admits_up_to_the_message_limit(self):
        box = _mailbox(max=2)
        first, second = box.admit(10), box.admit(10)
        self.assertIsNotNone(first)
        self.assertIsNotNone(second)
        self.assertIsNone(box.admit(10))
        self.assertEqual((box.depth, box.bytes), (2, 20))  # a refusal changes nothing

        box.release(first)
        self.assertIsNotNone(box.admit(10))

    def test_admits_up_to_the_byte_limit(self):
        box = _mailbox(max=100, max_bytes=100)
        self.assertIsNotNone(box.admit(60))
        self.assertIsNone(box.admit(50))  # 110 bytes would not fit
        self.assertIsNotNone(box.admit(40))  # exactly 100 does
        self.assertIsNone(box.admit(1))
        self.assertEqual((box.depth, box.bytes), (2, 100))

    def test_an_empty_mailbox_admits_a_message_of_any_size(self):
        box = _mailbox(max=10, max_bytes=100)
        big = box.admit(500)
        self.assertIsNotNone(big)
        self.assertIsNone(box.admit(1))  # nothing more fits while it is held
        box.release(big)
        self.assertEqual((box.depth, box.bytes), (0, 0))
        self.assertIsNotNone(box.admit(500))

    def test_enter_skips_the_check(self):
        box = _mailbox(max=1)
        box.admit(1)
        box.enter(5)
        self.assertEqual((box.depth, box.bytes), (2, 6))

    def test_a_message_is_accounted_from_admission_to_its_end(self):
        box = _mailbox()
        ran, dropped = box.admit(30), box.admit(20)
        box.started()
        snap = box.snapshot()
        self.assertEqual((snap["mailbox_depth"], snap["in_flight"]), (2, 1))

        box.finish(ran)
        box.expired()
        box.release(dropped)
        snap = box.snapshot()
        self.assertEqual((snap["mailbox_depth"], snap["processed_total"], snap["expired_total"]), (0, 1, 1))
        self.assertNotIn("in_flight", snap)
        self.assertGreaterEqual(snap["mailbox_latency_ms"], 0.0)
        self.assertEqual(box.bytes, 0)

    def test_depth_counts_what_waits_in_the_library(self):
        box = _mailbox()
        feed = _Feed(pending=3)
        box.watch(feed)
        box.admit(1)
        self.assertEqual(box.snapshot()["mailbox_depth"], 4)
        feed.pending_msgs = 0
        self.assertEqual(box.snapshot()["mailbox_depth"], 1)

        box.close()  # what still waits in the library will never be admitted
        feed.pending_msgs = 7
        self.assertTrue(box.closed)
        self.assertEqual(box.snapshot()["mailbox_depth"], 1)

    def test_snapshot_reports_the_limit_and_the_overload_counters(self):
        box = _mailbox(max=1)
        self.assertEqual(box.snapshot(), {"mailbox_depth": 0, "mailbox_latency_ms": 0.0, "processed_total": 0,
                                          "mailbox_max": 1})
        box.admit(1)
        box.refuse_call()
        box.drop_cast()
        box.drop_cast()
        snap = box.snapshot()
        self.assertEqual((snap["overloaded_total"], snap["dropped_total"]), (1, 2))
        self.assertNotIn("nats_dropped_total", snap)


class MailboxEpisodeTest(unittest.TestCase):
    def test_an_overload_episode_is_logged_once_at_each_end(self):
        lines = []
        box = _mailbox(max=4, max_bytes=1000, lines=lines)
        letters = [box.admit(100) for _ in range(4)]
        self.assertEqual(lines, [])

        box.refuse_call()
        box.drop_cast()
        box.drop_cast()
        box.refuse_call()
        self.assertEqual(len(lines), 1)  # nothing more inside the episode
        begun = json.loads(lines[0])
        self.assertEqual(begun["level"], "WARN")
        self.assertEqual(begun["msg"], "mailbox full (4 messages, 400 bytes; limit 4 messages, 1000 bytes): "
                                       "refusing calls and dropping casts")

        box.release(letters[0])  # 3 left: still above half the limit
        self.assertEqual(len(lines), 1)
        box.release(letters[1])  # 2 = 4 / 2: recovered
        self.assertEqual(len(lines), 2)
        ended = json.loads(lines[1])
        self.assertEqual(ended["level"], "INFO")
        self.assertEqual(ended["msg"], "mailbox recovered: refused 2 calls and dropped 2 casts while full")

        box.release(letters[2])
        self.assertEqual(len(lines), 2)  # no episode, nothing to report

        # A new episode starts its own count.
        for _ in range(3):
            box.admit(100)
        box.drop_cast()
        self.assertEqual(len(lines), 3)
        self.assertIn("mailbox full (4 messages, 400 bytes;", json.loads(lines[2])["msg"])

    def test_an_episode_at_the_byte_limit_ends_once_below_half_of_both_limits(self):
        # Far below the message limit, the mailbox hovers at its byte limit: every message handled
        # makes room for one more, and the one after that is refused. One episode, not one per refusal.
        lines = []
        box = _mailbox(max=100, max_bytes=1000, lines=lines)
        held = deque(box.admit(300) for _ in range(3))  # 900 bytes: the next 300 do not fit
        for _ in range(5):
            self.assertIsNone(box.admit(300))
            box.refuse_call()
            box.started()
            box.finish(held.popleft())  # 600 bytes left: above half the byte limit
            held.append(box.admit(300))
        while held:
            box.release(held.popleft())

        msgs = [json.loads(line)["msg"] for line in lines]
        self.assertEqual(sum(m.startswith("mailbox full") for m in msgs), 1)
        self.assertEqual(msgs[-1], "mailbox recovered: refused 5 calls and dropped 0 casts while full")
        self.assertEqual(sum(m.startswith("mailbox recovered") for m in msgs), 1)

    def test_a_limit_of_one_recovers_when_empty(self):
        lines = []
        box = _mailbox(max=1, lines=lines)
        held = box.admit(1)
        box.drop_cast()
        box.release(held)
        self.assertEqual(json.loads(lines[-1])["msg"], "mailbox recovered: refused 0 calls and dropped 1 casts while full")


class MailboxRoomTest(unittest.IsolatedAsyncioTestCase):
    async def test_vacancy_is_bounded_by_the_message_limit_and_waits_for_a_release(self):
        box = _mailbox(max=2)
        self.assertEqual(box.vacancy(128, 0), (2, None))
        first = box.admit(1)
        box.admit(1)
        self.assertEqual(box.room, 0)

        room, released = box.vacancy(128, 0)
        self.assertEqual(room, 0)
        await asyncio.sleep(0)
        self.assertFalse(released.done())
        box.release(first)
        await asyncio.wait_for(released, timeout=1)
        self.assertEqual(box.vacancy(128, 0), (1, None))

    async def test_vacancy_is_bounded_by_the_bytes_left_at_the_largest_size(self):
        box = _mailbox(max=100, max_bytes=1000)
        filler = box.enter(300)
        self.assertEqual(box.vacancy(128, 0), (99, None), "a size not known yet: by count alone")
        self.assertEqual(box.vacancy(128, 200), (3, None), "700 bytes left take 3 casts of 200")
        self.assertEqual(box.vacancy(2, 200), (2, None), "never more than wanted")
        box.release(filler)
        box.enter(1200)  # entered without the check: past the byte limit
        room, released = box.vacancy(128, 100)
        self.assertEqual(room, 0, "no room below zero")
        self.assertIsNotNone(released)

    async def test_an_empty_mailbox_has_room_for_one_message_however_large(self):
        box = _mailbox(max=100, max_bytes=1000)
        self.assertEqual(box.vacancy(128, 5000), (1, None))

    async def test_a_release_before_the_wait_is_not_missed(self):
        box = _mailbox(max=1)
        held = box.enter()
        _, released = box.vacancy(128, 0)
        box.release(held)  # before the reader got to await
        await asyncio.wait_for(released, timeout=1)

    async def test_closing_wakes_a_reader_without_room(self):
        box = _mailbox(max=1)
        box.enter()
        _, released = box.vacancy(128, 0)
        box.close()
        await asyncio.wait_for(released, timeout=1)
        room, released = box.vacancy(128, 0)
        self.assertEqual(room, 0)
        self.assertTrue(released.done(), "a closed mailbox never has room, nor anything to wait for")

    async def test_room_is_counted_by_messages_entered_without_the_check(self):
        box = _mailbox(max=1)
        box.enter()
        self.assertEqual(box.room, 0)
        room, released = box.vacancy(128, 0)
        self.assertEqual(room, 0)
        await asyncio.sleep(0)
        self.assertFalse(released.done())

    async def test_wait_closed_returns_once_the_mailbox_closes(self):
        box = _mailbox()
        closing = asyncio.ensure_future(box.wait_closed())
        await asyncio.sleep(0)
        self.assertFalse(closing.done())
        box.close()
        await asyncio.wait_for(closing, timeout=1)
        await asyncio.wait_for(box.wait_closed(), timeout=1)  # and at once from then on


class LibraryDropTest(unittest.IsolatedAsyncioTestCase):
    def test_only_drops_on_a_mailbox_subscription_are_counted(self):
        box = _mailbox()
        mine, other = _Feed(), _Feed()
        box.watch(mine)
        self.assertTrue(box.count_library_drop(SlowConsumerError(subject="aether.mb.t.cast", reply="", sid=1, sub=mine)))
        self.assertFalse(box.count_library_drop(SlowConsumerError(subject="elsewhere", reply="", sid=2, sub=other)))
        self.assertFalse(box.count_library_drop(RuntimeError("not a drop")))
        self.assertEqual(box.snapshot()["nats_dropped_total"], 1)

    async def test_the_error_callback_leaves_every_other_error_to_the_nats_log(self):
        box = _mailbox()
        mine = _Feed()
        box.watch(mine)
        on_error = aether._nats_error_cb(box)
        with self.assertLogs("nats.aio.client", level="ERROR") as logged:
            await on_error(SlowConsumerError(subject="aether.mb.t.cast", reply="", sid=1, sub=mine))
            await on_error(SlowConsumerError(subject="elsewhere", reply="", sid=2, sub=_Feed()))
            await on_error(RuntimeError("stale connection"))
        self.assertEqual(len(logged.records), 2)
        self.assertEqual(box.nats_dropped, 1)

    def test_connect_kwargs_carry_the_error_callback(self):
        async def on_error(_err):
            pass

        self.assertIs(aether._connect_kwargs("probe", error_cb=on_error)["error_cb"], on_error)
        self.assertNotIn("error_cb", aether._connect_kwargs("probe"))


class _Msg:
    """Stands in for a received message."""

    def __init__(self, subject, data, reply=""):
        self.subject, self.data, self.reply = subject, data, reply
        self.responses = []

    async def respond(self, data):
        self.responses.append(json.loads(data))


class _UnsentMsg(_Msg):
    """A received message whose answer cannot be sent: the connection is reconnecting with its
    pending buffer full."""

    async def respond(self, data):
        raise OutboundBufferLimitError()


class _Sub:
    """Stands in for a subscription that has the given messages waiting."""

    def __init__(self, msgs):
        self._msgs = msgs

    @property
    async def messages(self):
        for m in self._msgs:
            yield m


def _wire(kind, op, call_id="x", pad=0):
    return json.dumps({"v": 1, "id": call_id, "kind": kind, "op": op, "payload": {"pad": "x" * pad}}).encode()


class MailboxReaderTest(unittest.IsolatedAsyncioTestCase):
    async def _read(self, box, msgs, lines=None):
        calls, casts = [], []
        log = _logger([] if lines is None else lines)
        await aether._read_mailbox(_Sub(msgs), box, log,
                                   lambda e, msg, letter: calls.append((e["id"], letter)),
                                   lambda e, letter: casts.append((e["id"], letter)))
        return calls, casts

    async def test_a_call_that_does_not_fit_is_answered_at_once(self):
        box = _mailbox(max=2, max_bytes=5000)
        held = _Msg("aether.mb.t.call", _wire("call", "hold", "c-1"), reply="_INBOX.1")
        refused = _Msg("aether.mb.t.call", _wire("call", "write", "c-3"), reply="_INBOX.3")
        calls, casts = await self._read(box, [held, _Msg("aether.mb.t.cast", _wire("cast", "tick", "k-2")), refused])

        self.assertEqual([c[0] for c in calls], ["c-1"])
        self.assertEqual([c[0] for c in casts], ["k-2"])
        self.assertEqual(held.responses, [])  # admitted: its handler answers it
        self.assertEqual(refused.responses, [aether._overloaded_reply({"id": "c-3"}, 2, 5000)])
        self.assertEqual(box.snapshot()["overloaded_total"], 1)

    async def test_a_cast_that_does_not_fit_is_dropped(self):
        box = _mailbox(max=100, max_bytes=400)
        msgs = [_Msg("aether.mb.t.cast", _wire("cast", "tick", f"k-{i}", pad=100)) for i in range(5)]
        _, casts = await self._read(box, msgs)
        self.assertEqual([c[0] for c in casts], ["k-0", "k-1"])  # two of 175 bytes fit in 400
        self.assertEqual(box.snapshot()["dropped_total"], 3)

    async def test_a_call_nobody_waits_for_is_dropped_like_a_cast(self):
        box = _mailbox(max=1)
        box.admit(1)
        orphan = _Msg("aether.mb.t.call", _wire("call", "write"))  # no reply subject
        await self._read(box, [orphan])
        snap = box.snapshot()
        self.assertEqual((snap.get("overloaded_total"), snap["dropped_total"]), (None, 1))
        self.assertEqual(orphan.responses, [])

    async def test_a_refusal_that_cannot_be_sent_does_not_stop_the_reader(self):
        box = _mailbox(max=1)
        held = _Msg("aether.mb.t.call", _wire("call", "hold", "c-1"), reply="_INBOX.1")
        unsent = _UnsentMsg("aether.mb.t.call", _wire("call", "write", "c-2"), reply="_INBOX.2")
        later = _Msg("aether.mb.t.call", _wire("call", "write", "c-3"), reply="_INBOX.3")
        calls, _ = await self._read(box, [held, unsent, later])

        self.assertEqual([c[0] for c in calls], ["c-1"])
        self.assertEqual(later.responses, [aether._overloaded_reply({"id": "c-3"}, 1, box.limits.max_bytes)],
                         "the reader goes on past the answer it could not send")
        self.assertEqual(box.snapshot()["overloaded_total"], 2, "the unanswered refusal is counted all the same")

    async def test_a_refused_call_that_is_not_an_envelope_is_counted_and_not_answered(self):
        lines = []
        box = _mailbox(max=1)
        box.admit(1)
        garbage = _Msg("aether.mb.t.call", b"not json", reply="_INBOX.9")
        await self._read(box, [garbage], lines)
        self.assertEqual(box.snapshot()["overloaded_total"], 1, "refused before it is decoded, as in Go")
        self.assertEqual(garbage.responses, [], "an admitted one would not be answered either")
        self.assertEqual(lines, [])

    async def test_info_and_garbage_never_reach_a_handler(self):
        lines = []
        box = _mailbox()
        calls, casts = await self._read(box, [
            _Msg("aether.mb.t.info", _wire("info", "ping")),
            _Msg("aether.mb.t.cast", b"not json"),
            _Msg("aether.mb.t.call", b"[1, 2]", reply="_INBOX.9"),
        ], lines)
        self.assertEqual((calls, casts), ([], []))
        self.assertEqual((box.depth, box.bytes), (0, 0))  # the garbage cast was admitted, then let go
        self.assertEqual([json.loads(line)["msg"] for line in lines], ["dropping a message that is not an envelope"] * 2)

    async def test_reading_stops_once_the_mailbox_closes(self):
        box = _mailbox()
        box.close()
        calls, casts = await self._read(box, [_Msg("aether.mb.t.cast", _wire("cast", "tick"))])
        self.assertEqual((calls, casts, box.depth), ([], [], 0))


class MailboxQueueTest(unittest.IsolatedAsyncioTestCase):
    async def test_jobs_run_one_at_a_time_in_order_and_join_waits_for_them(self):
        lines = []
        box = _mailbox(max=10, lines=lines)
        queue = aether._MailboxQueue(box, _logger(lines))
        worker = asyncio.ensure_future(queue.run())
        order, gate = [], asyncio.Event()

        async def job(n):
            order.append(f"start-{n}")
            if n == 0:
                await gate.wait()
            order.append(f"end-{n}")

        async def broken():
            raise ConnectionError("the bus went away mid-reply")

        queue.put(lambda: job(0))
        queue.put(broken)
        queue.put(lambda: job(2))
        joined = asyncio.ensure_future(queue.join())
        await asyncio.sleep(0)
        self.assertEqual(order, ["start-0"])
        self.assertFalse(joined.done())

        gate.set()
        await asyncio.wait_for(joined, timeout=1)
        self.assertEqual(order, ["start-0", "end-0", "start-2", "end-2"])  # the failing job did not stop the worker
        self.assertEqual(json.loads(lines[0])["msg"], "handling a message failed outside its handler")
        worker.cancel()


# --- end to end: thralls in this event loop on a real nats-server ---


async def _start_server():
    port = random.randint(20000, 21000)
    proc = subprocess.Popen([NATS_SERVER, "-a", "127.0.0.1", "-p", str(port)],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(100):
        with socket.socket() as s:
            s.settimeout(0.2)
            if s.connect_ex(("127.0.0.1", port)) == 0:
                break
        await asyncio.sleep(0.05)
    return proc, f"nats://127.0.0.1:{port}"


class _Latch:
    """A handler step the test controls: entered is set when a handler reaches it, and the handler
    goes on once the test opens it."""

    def __init__(self):
        self.entered = asyncio.Event()
        self._open = asyncio.Event()

    async def wait(self):
        self.entered.set()
        await self._open.wait()

    def open(self):
        self._open.set()


@unittest.skipUnless(NATS_SERVER, "nats-server not on PATH")
class _BusTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.server, self.url = await _start_server()
        self.nc = await nats.connect(self.url)
        self.client = aether.Client(self.nc, APP)
        self.thralls = []

    async def asyncTearDown(self):
        for name, task in self.thralls:
            if not task.done():
                await self._drain(name)
        for _, task in self.thralls:
            try:
                await asyncio.wait_for(task, timeout=5)
            except asyncio.TimeoutError:
                pass
        await self.nc.close()
        self.server.terminate()
        self.server.wait()

    async def _start(self, starter, defn, name, mailbox_max=None, mailbox_max_bytes=None):
        """Start a thrall in this event loop the way the lord would - identity and limits through
        the environment - and return its task once its first heartbeat shows it is listening."""
        env = {"AETHER_NATS_URL": self.url, "AETHER_APP": APP, "AETHER_NAME": name,
               "AETHER_LOG_LEVEL": "error", "AETHER_HEARTBEAT_INTERVAL_MS": "100",
               "AETHER_DURABLE": None, "AETHER_DEADLINE_SKEW_MS": None,
               "AETHER_SINGLETON_BUCKET": None, "AETHER_LORD_BUCKET": None,
               aether._ENV_MAILBOX_MAX: mailbox_max, aether._ENV_MAILBOX_MAX_BYTES: mailbox_max_bytes}
        beats = await self.nc.subscribe(aether._sub_hb(name))
        try:
            with _env(env):
                task = asyncio.create_task(starter(defn))
                self.thralls.append((name, task))
                await beats.next_msg(timeout=5)
        finally:
            await beats.unsubscribe()
        return task

    async def _drain(self, name):
        await self.nc.publish(aether._sub_ctl(name), aether._encode({"v": 1, "kind": "ctl", "to": name, "op": "drain"}))

    async def _heartbeat(self, name, want):
        """Wait for a heartbeat of the thrall that satisfies want and return its payload."""
        sub = await self.nc.subscribe(aether._sub_hb(name))
        try:
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                try:
                    msg = await sub.next_msg(timeout=1)
                except NatsTimeoutError:
                    continue
                metrics = json.loads(msg.data).get("payload") or {}
                if want(metrics):
                    return metrics
        finally:
            await sub.unsubscribe()
        self.fail(f"no matching heartbeat from {name}")

    async def _refused_at_once(self, target, op, payload=None):
        """Call op and assert the mailbox refused it with "overloaded", long before the timeout."""
        started = time.monotonic()
        with self.assertRaises(aether.CallError) as raised:
            await self.client.call(target, op, payload, timeout=5)
        self.assertLess(time.monotonic() - started, 2)
        self.assertTrue(aether.is_overloaded(raised.exception))
        self.assertTrue(raised.exception.retryable)
        return raised.exception


def _counter(latch, handled=None):
    """A GenServer whose hold call waits on latch and whose tick cast counts (and records its id)."""
    async def hold(_payload, state, _ctx):
        await latch.wait()
        return "released", state

    def tick(payload, state, _ctx):
        if handled is not None:
            handled.append((payload or {}).get("n"))
        return {**state, "ticks": state["ticks"] + 1}

    def ticks(_payload, state, _ctx):
        return state["ticks"], state

    return aether.def_thrall(name="", init=lambda _ctx: {"ticks": 0},
                             handle_call={"hold": hold, "ticks": ticks, "echo": lambda p, s, _c: (p, s)},
                             handle_cast={"tick": tick})


class GenServerMailboxTest(_BusTest):
    async def test_a_call_into_a_full_mailbox_is_refused_at_once(self):
        latch = _Latch()
        await self._start(aether.start, _counter(latch), "full", mailbox_max="2")
        held = asyncio.create_task(self.client.call("full", "hold", timeout=5))
        await asyncio.wait_for(latch.entered.wait(), timeout=5)
        await self.client.cast("full", "tick")  # admitted: the mailbox now holds 2

        err = await self._refused_at_once("full", "echo", {"n": 1})
        self.assertEqual(err.message, f"mailbox full (at most 2 messages or {aether.DEFAULT_MAILBOX_MAX_BYTES} bytes), "
                                      "call refused before it could be handled")

        latch.open()
        self.assertEqual(await held, "released")
        self.assertEqual(await self.client.call("full", "ticks"), 1)
        beat = await self._heartbeat("full", lambda m: m.get("processed_total") == 3)
        self.assertEqual((beat["overloaded_total"], beat["mailbox_max"], beat["mailbox_depth"]), (1, 2, 0))
        self.assertNotIn("dropped_total", beat)

    async def test_casts_beyond_the_limit_are_dropped_and_counted(self):
        latch, handled = _Latch(), []
        await self._start(aether.start, _counter(latch, handled), "flood", mailbox_max="5")
        held = asyncio.create_task(self.client.call("flood", "hold", timeout=5))
        await asyncio.wait_for(latch.entered.wait(), timeout=5)
        sent = 50
        for n in range(sent):
            await self.client.cast("flood", "tick", {"n": n})
        # A call sent after the casts is read after them: refused, it proves they all met a full mailbox.
        await self._refused_at_once("flood", "ticks")

        latch.open()
        await held
        ticks = await self.client.call("flood", "ticks")
        beat = await self._heartbeat("flood", lambda m: m.get("dropped_total", 0) > 0 and m["mailbox_depth"] == 0)
        self.assertEqual(ticks, 4)  # the hold took the fifth place
        self.assertEqual(handled, [0, 1, 2, 3])  # the first ones, in order
        self.assertEqual(ticks + beat["dropped_total"] + beat.get("nats_dropped_total", 0), sent)

    async def test_the_byte_limit_turns_away_what_the_count_would_admit(self):
        latch = _Latch()
        await self._start(aether.start, _counter(latch), "bytes", mailbox_max="100", mailbox_max_bytes="3000")
        held = asyncio.create_task(self.client.call("bytes", "hold", timeout=5))
        await asyncio.wait_for(latch.entered.wait(), timeout=5)

        await self.client.cast("bytes", "tick", {"pad": "x" * 1500})  # fits beside the hold
        await self.client.cast("bytes", "tick", {"pad": "x" * 1500})  # would pass 3000 bytes
        await self.client.cast("bytes", "tick", {"n": 0})  # a small one still fits
        beat = await self._heartbeat("bytes", lambda m: m["mailbox_depth"] == 3)  # all three judged
        self.assertEqual((beat["dropped_total"], beat["mailbox_max"]), (1, 100))

        latch.open()
        await held
        self.assertEqual(await self.client.call("bytes", "ticks"), 2)

    async def test_a_message_larger_than_the_byte_limit_enters_an_empty_mailbox(self):
        latch = _Latch()
        await self._start(aether.start, _counter(latch), "big", mailbox_max="10", mailbox_max_bytes="1000")
        big = "x" * (self.nc.max_payload - 1024)  # far past the mailbox's bytes, within the bus's
        self.assertEqual(await self.client.call("big", "echo", {"pad": big}), {"pad": big})
        await self.client.cast("big", "tick", {"pad": big})
        self.assertEqual(await self.client.call("big", "ticks"), 1)
        beat = await self._heartbeat("big", lambda m: m["processed_total"] == 3)
        for counter in ("overloaded_total", "dropped_total", "nats_dropped_total"):
            self.assertNotIn(counter, beat)

    async def test_depth_counts_the_running_handler_and_what_waits(self):
        latch = _Latch()
        await self._start(aether.start, _counter(latch), "depth", mailbox_max="not-a-number")
        held = asyncio.create_task(self.client.call("depth", "hold", timeout=5))
        await asyncio.wait_for(latch.entered.wait(), timeout=5)
        for n in range(7):
            await self.client.cast("depth", "tick", {"n": n})

        beat = await self._heartbeat("depth", lambda m: m["mailbox_depth"] == 8)
        self.assertEqual((beat["in_flight"], beat["mailbox_max"]), (1, aether.DEFAULT_MAILBOX_MAX))  # invalid env: default

        latch.open()
        await held
        beat = await self._heartbeat("depth", lambda m: m["mailbox_depth"] == 0)
        self.assertEqual(beat["processed_total"], 8)

    async def test_drain_finishes_everything_admitted(self):
        latch, handled, terminated = _Latch(), [], []
        defn = _counter(latch, handled)
        defn.terminate = lambda reason, state: terminated.append((reason, state["ticks"], list(handled)))
        task = await self._start(aether.start, defn, "drain", mailbox_max="6")
        held = asyncio.create_task(self.client.call("drain", "hold", timeout=5))
        await asyncio.wait_for(latch.entered.wait(), timeout=5)
        for n in range(5):
            await self.client.cast("drain", "tick", {"n": n})
        await self._refused_at_once("drain", "ticks")  # all five are admitted: the mailbox is full

        await self._drain("drain")
        while True:  # the drain has begun once the thrall stops listening
            try:
                # Refused while the mailbox still reads; a call read just as it closes goes unanswered.
                await self.client.call("drain", "ticks", timeout=0.5)
            except NoRespondersError:
                break
            except (aether.CallError, NatsTimeoutError):
                continue
        latch.open()
        self.assertEqual(await held, "released")
        await asyncio.wait_for(task, timeout=5)
        self.assertEqual(terminated, [("drain", 5, [0, 1, 2, 3, 4])])  # every admitted cast ran before terminate

    async def test_a_burst_in_one_read_is_judged_by_the_mailbox_not_lost_in_the_library(self):
        # nats-py parses a whole socket read before the reading task runs, so both calls sit in the
        # library at once. Had the library the mailbox's limit of one, it would discard the second
        # in silence; the mailbox answers it.
        latch = _Latch()
        await self._start(aether.start, _counter(latch), "burst", mailbox_max="1")
        replies = await self.nc.subscribe("burst.replies.*")
        for call_id in ("hold", "late"):
            await self.nc.publish(aether._sub_call(APP, "burst"), aether._encode(
                {"v": 1, "id": call_id, "kind": "call", "to": "burst", "op": "hold" if call_id == "hold" else "echo",
                 "payload": {}}), reply=f"burst.replies.{call_id}")
        await self.nc.flush()

        refused = json.loads((await replies.next_msg(timeout=2)).data)
        self.assertEqual((refused["id"], refused["error"]["type"]), ("late", "overloaded"))
        await asyncio.wait_for(latch.entered.wait(), timeout=5)
        latch.open()
        self.assertEqual(json.loads((await replies.next_msg(timeout=2)).data)["payload"], "released")
        await replies.unsubscribe()
        beat = await self._heartbeat("burst", lambda m: m["mailbox_depth"] == 0)
        self.assertEqual(beat["overloaded_total"], 1)
        self.assertNotIn("nats_dropped_total", beat)

    async def test_library_discards_are_counted_only_on_mailbox_subscriptions(self):
        # Nobody reads these subscriptions, so the library keeps one message on each and discards
        # the rest, reporting every one to the connection's error callback.
        box = _mailbox()
        nc = await nats.connect(self.url, **aether._connect_kwargs("probe", error_cb=aether._nats_error_cb(box)))
        try:
            fed = await nc.subscribe("fed", pending_msgs_limit=1)
            box.watch(fed)
            await nc.subscribe("other", pending_msgs_limit=1)
            with self.assertLogs("nats.aio.client", level="ERROR") as logged:
                for _ in range(10):
                    await self.nc.publish("fed", b"x")
                    await self.nc.publish("other", b"x")
                await self.nc.flush()
                await nc.flush()  # a round trip after the burst: every message has been parsed
            self.assertEqual(box.nats_dropped, 9)
            self.assertEqual(len(logged.records), 9)  # the other subscription's discards, as before
            self.assertEqual(box.snapshot()["mailbox_depth"], 1)  # the one the library kept
        finally:
            await nc.close()


class PoolMailboxTest(_BusTest):
    async def test_running_and_waiting_requests_count_towards_the_limit(self):
        latch = _Latch()
        entered = []

        async def serve(_req, _shared, _ctx):
            entered.append(1)
            await latch.wait()
            return aether.text_response(200, "ok")

        await self._start(aether.start, aether.def_web(serve=serve, concurrency=2), "web", mailbox_max="3")
        requests = [asyncio.create_task(self.client.call("web", aether.OP_HTTP_REQUEST, {}, timeout=5)) for _ in range(3)]
        beat = await self._heartbeat("web", lambda m: m["mailbox_depth"] == 3)
        self.assertEqual(beat["in_flight"], 2)  # two run, one waits for a slot

        await self._refused_at_once("web", aether.OP_HTTP_REQUEST, {})
        latch.open()
        for r in requests:
            self.assertEqual((await r)["status"], 200)
        self.assertEqual(len(entered), 3)
        beat = await self._heartbeat("web", lambda m: m["mailbox_depth"] == 0)
        self.assertEqual((beat["overloaded_total"], beat["processed_total"]), (1, 3))


class FSMMailboxTest(_BusTest):
    async def test_the_state_machine_has_the_same_bounded_mailbox(self):
        latch, ticks = _Latch(), []

        async def hold(_ev, data, _ctx):
            await latch.wait()
            return aether.Outcome(data=data, reply="released")

        def tick(_ev, data, _ctx):
            ticks.append(1)
            return aether.Outcome(data=data + 1, reply=data + 1)

        fsm = aether.FSM(name="", initial="on", init=lambda _ctx: 0,
                         states={"on": aether.State(on={"hold": aether.Reaction(fn=hold), "tick": aether.Reaction(fn=tick)})})
        await self._start(aether.start_fsm, fsm, "gate", mailbox_max="2")
        held = asyncio.create_task(self.client.call("gate", "hold", timeout=5))
        await asyncio.wait_for(latch.entered.wait(), timeout=5)
        await self.client.cast("gate", "tick")  # admitted
        await self.client.cast("gate", "tick")  # dropped
        await self._refused_at_once("gate", "tick")

        latch.open()
        self.assertEqual(await held, "released")
        self.assertEqual(await self.client.call("gate", "_state"), {"state": "on"})
        self.assertEqual(len(ticks), 1)
        beat = await self._heartbeat("gate", lambda m: m["mailbox_depth"] == 0)
        self.assertEqual((beat["overloaded_total"], beat["dropped_total"], beat["mailbox_max"]), (1, 1, 2))


class EventManagerMailboxTest(_BusTest):
    async def test_the_event_manager_has_the_same_bounded_mailbox(self):
        latch, seen = _Latch(), []

        async def handle(ev, state, _ctx):
            if ev.op == "hold":
                await latch.wait()
            seen.append(ev.op)
            return state

        mgr = aether.EventManager(name="", handlers={"h": aether.Handler(handle_event=handle)})
        await self._start(aether.start_event, mgr, "events", mailbox_max="2")
        await self.client.cast("events", "hold")
        await asyncio.wait_for(latch.entered.wait(), timeout=5)
        await self.client.cast("events", "kept")
        await self.client.cast("events", "dropped")
        await self._refused_at_once("events", "anything")  # full: refused rather than told "async"

        latch.open()
        beat = await self._heartbeat("events", lambda m: m["mailbox_depth"] == 0 and m["processed_total"] == 2)
        self.assertEqual(seen, ["hold", "kept"])
        self.assertEqual((beat["overloaded_total"], beat["dropped_total"]), (1, 1))
        # With room again a call gets the usual answer, and answering it gives its place back: more
        # calls than the mailbox holds, one after another, are all told "async", none "overloaded".
        for _ in range(3):
            with self.assertRaises(aether.CallError) as raised:
                await self.client.call("events", "anything", timeout=5)
            self.assertEqual(raised.exception.type, "events_async")
        beat = await self._heartbeat("events", lambda m: m["mailbox_depth"] == 0)
        self.assertEqual((beat["processed_total"], beat["overloaded_total"]), (2, 1))


@unittest.skipUnless(NATS_SERVER, "nats-server not on PATH")
class MailboxMemoryTest(unittest.IsolatedAsyncioTestCase):
    """A flood far beyond the limit must not grow the thrall's memory: the peer runs as its own
    process with a mailbox of 50 messages / 1 MiB and reports its peak resident set. Its mailbox is
    held until the test signals it, once the whole flood has reached it."""

    async def asyncSetUp(self):
        self.server, self.url = await _start_server()
        self.nc = await nats.connect(self.url)
        env = {**os.environ, "AETHER_NATS_URL": self.url, "AETHER_APP": APP, "AETHER_NAME": "mem",
               "AETHER_LOG_LEVEL": "error", "AETHER_HEARTBEAT_INTERVAL_MS": "100",
               aether._ENV_MAILBOX_MAX: "50", aether._ENV_MAILBOX_MAX_BYTES: str(MiB)}
        self.peer = subprocess.Popen([sys.executable, PEER], env=env, stdout=subprocess.DEVNULL)
        self.client = aether.Client(self.nc, APP)
        for _ in range(100):
            try:
                await self.client.call("mem", "ticks", timeout=0.2)
                return
            except (NoRespondersError, NatsTimeoutError):
                await asyncio.sleep(0.05)
        self.fail("peer did not become ready")

    async def asyncTearDown(self):
        self.peer.terminate()
        self.peer.wait()
        await self.nc.close()
        self.server.terminate()
        self.server.wait()

    async def test_a_flood_beyond_the_limit_does_not_grow_memory(self):
        before = (await self.client.call("mem", "mem"))["rss_bytes"]
        held = asyncio.create_task(self.client.call("mem", "hold", timeout=120))
        await asyncio.sleep(0)

        pad = "x" * (64 * 1024)
        sent = 1700  # ~107 MiB
        started = time.monotonic()
        for _ in range(sent):
            await self.client.cast("mem", "tick", {"pad": pad})
        await self.nc.flush()
        flooded_in = time.monotonic() - started
        # The casts arrive behind the hold, so each meets a held mailbox: it is opened only once the
        # peer has accounted for all of them, held (the hold call among them) or dropped.
        await _peer_heartbeat(self.nc, "mem", lambda m: m["mailbox_depth"] + m.get("dropped_total", 0)
                              + m.get("nats_dropped_total", 0) == sent + 1, timeout=60)
        self.peer.send_signal(signal.SIGUSR1)

        self.assertEqual(await held, "released")
        ticks = (await self.client.call("mem", "ticks"))["ticks"]
        after = (await self.client.call("mem", "mem"))["rss_bytes"]
        beat = await _peer_heartbeat(self.nc, "mem", lambda m: m["mailbox_depth"] == 0 and "dropped_total" in m)
        dropped = beat["dropped_total"] + beat.get("nats_dropped_total", 0)

        growth = after - before
        print(f"\nmemory: {sent * len(pad) / MiB:.0f} MiB sent, peak RSS {before / MiB:.1f} -> {after / MiB:.1f} MiB "
              f"(+{growth / MiB:.1f} MiB), handled {ticks}, dropped {beat['dropped_total']}, "
              f"library dropped {beat.get('nats_dropped_total', 0)}, flood {flooded_in:.2f} s", file=sys.stderr)
        self.assertGreater(dropped, sent // 2)
        self.assertEqual(ticks + dropped, sent)
        self.assertLess(growth, 1 * MiB + 32 * MiB)


async def _peer_heartbeat(nc, name, want, timeout=5):
    sub = await nc.subscribe(aether._sub_hb(name))
    try:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                msg = await sub.next_msg(timeout=1)
            except NatsTimeoutError:
                continue
            metrics = json.loads(msg.data).get("payload") or {}
            if want(metrics):
                return metrics
    finally:
        await sub.unsubscribe()
    raise AssertionError(f"no matching heartbeat from {name}")


if __name__ == "__main__":
    unittest.main()
