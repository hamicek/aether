"""Tests of Client.call(wait_for_target=...), mirroring the Go SDK's waittarget_test.go. What they pin
is the promise that makes the option safe: a call is sent again only when nobody received it, so a
target that did receive it - and then timed out, refused or was overloaded - handles it exactly
once. And a wait from a handler never outlives the caller of the message the handler is handling.
The bus tests spawn `nats-server` if present and skip otherwise; CI installs it.

Run: uv run --with nats-py -m unittest waittarget_test   (from sdk/python)
"""

import asyncio
import json
import os
import random
import shutil
import socket
import subprocess
import sys
import time
import unittest

import nats
from nats.errors import NoRespondersError, TimeoutError as NatsTimeoutError

import aether

NATS_SERVER = shutil.which("nats-server")
SDK_DIR = os.path.dirname(os.path.abspath(__file__))
FIRST_PAUSE = aether._WAIT_FIRST_PAUSE
# What a timing assertion allows on top of the ideal: sleeps overrun, and a loaded CI runner overruns
# them more.
TIMING_SLACK = 0.3

# The clock thrall reports what its Ctx carries, relays a call to a target that never comes up,
# reporting on test.relayed how that wait ended, and fetches from the target named in the payload,
# waiting for it. It runs as a process of its own, as a thrall does.
# CONCURRENCY in its environment makes it a concurrent (web-style) thrall, with a Ctx per request.
CLOCK_THRALL = """
import json, os, time
import aether
from nats.errors import NoRespondersError

async def relay(_p, s, ctx):
    started = time.monotonic()
    outcome = "ok"
    try:
        await ctx.call("ghost", "anything", wait_for_target=60)
    except NoRespondersError:
        outcome = "no_responders"
    except Exception as ex:
        outcome = type(ex).__name__
    await ctx.nats.publish("test.relayed", json.dumps({"outcome": outcome,
                           "waited": time.monotonic() - started}).encode())
    return outcome, s

async def fetch(p, s, ctx):
    return await ctx.call(p["target"], "lookup", wait_for_target=60), s

aether.run(aether.ThrallDef(
    name=os.environ["AETHER_NAME"],
    init=lambda ctx: -1,
    handle_call={
        "deadline": lambda _p, s, ctx: (ctx._deadline or 0, s),
        "cast_deadline": lambda _p, s, ctx: (s, s),
        "relay": relay,
        "fetch": fetch,
    },
    handle_cast={"observe": lambda _p, _s, ctx: ctx._deadline or 0},
    _concurrency=int(os.environ.get("CONCURRENCY", "1")),
))
"""


async def _start_server():
    port = random.randint(21000, 22000)
    proc = subprocess.Popen([NATS_SERVER, "-a", "127.0.0.1", "-p", str(port)],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(100):
        with socket.socket() as s:
            s.settimeout(0.2)
            if s.connect_ex(("127.0.0.1", port)) == 0:
                break
        await asyncio.sleep(0.05)
    return proc, f"nats://127.0.0.1:{port}"


class _Notices:
    """Counts the on_waiting_for_target notifications and checks they name the target."""

    def __init__(self, test: unittest.TestCase, target: str) -> None:
        self.test, self.target, self.waited = test, target, []

    def __call__(self, target: str, waited: float) -> None:
        self.test.assertEqual(target, self.target)
        self.test.assertGreaterEqual(waited, 0)
        self.waited.append(waited)


@unittest.skipUnless(NATS_SERVER, "nats-server not on PATH")
class WaitForTargetTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.server, self.url = await _start_server()
        self.nc = await nats.connect(self.url)
        self.client = aether.Client(self.nc, "os")
        self.thralls = []

    async def asyncTearDown(self):
        for p in self.thralls:
            p.terminate()
        for p in self.thralls:
            p.wait()
        await self.nc.close()
        self.server.terminate()
        self.server.wait()

    async def _stub(self, name, reply=None):
        """Answer calls on a thrall's call subject with reply (never, when None); return the list
        of the requests received."""
        received = []

        async def handle(msg):
            req = json.loads(msg.data)
            received.append(req)
            if reply is not None:
                await msg.respond(json.dumps(reply(req)).encode())

        await self.nc.subscribe(aether._sub_call("os", name), cb=handle)
        await self.nc.flush()
        return received

    async def _start_clock(self, name, concurrency=1):
        env = {**os.environ, "AETHER_NATS_URL": self.url, "AETHER_APP": "os", "AETHER_NAME": name,
               "AETHER_LOG_LEVEL": "error", "CONCURRENCY": str(concurrency),
               "PYTHONPATH": SDK_DIR + os.pathsep + os.environ.get("PYTHONPATH", "")}
        self.thralls.append(subprocess.Popen([sys.executable, "-c", CLOCK_THRALL], env=env,
                                             stdout=subprocess.DEVNULL))
        await self.client.call(name, "deadline", wait_for_target=10)

    async def test_target_that_comes_up_later(self):
        async def come_up():
            await asyncio.sleep(1)
            return await self._stub("registry", lambda req: aether._ok_reply(req, "up"))

        notices = _Notices(self, "registry")
        later = asyncio.create_task(come_up())
        started = time.monotonic()
        got = await self.client.call("registry", "lookup", wait_for_target=3, trace="boot-1",
                                     on_waiting_for_target=notices)
        received = await later
        self.assertEqual(got, "up")
        self.assertGreaterEqual(time.monotonic() - started, 1)
        self.assertTrue(notices.waited, "the caller was not told it was waiting for the target")
        # The call that got through carries the caller's trace.
        self.assertEqual([r["trace"] for r in received], ["boot-1"])

    async def test_target_that_comes_up_after_the_last_full_pause(self):
        # Attempts at 0, 0.1, 0.3, 0.7 and 1.5 s miss it; the pause after 1.5 s is cut to end with
        # the wait at 2 s, where it is found.
        async def come_up():
            await asyncio.sleep(1.6)
            await self._stub("late", lambda req: aether._ok_reply(req, "up"))

        later = asyncio.create_task(come_up())
        self.assertEqual(await self.client.call("late", "lookup", wait_for_target=2), "up")
        await later

    async def test_a_nan_wait_does_not_wait(self):
        started = time.monotonic()
        with self.assertRaises(NoRespondersError):
            await self.client.call("ghost", "anything", wait_for_target=float("nan"))
        self.assertLess(time.monotonic() - started, FIRST_PAUSE)

    async def test_target_that_never_comes_up(self):
        max_wait = 0.7
        notices = _Notices(self, "ghost")
        started = time.monotonic()
        with self.assertRaises(NoRespondersError):
            await self.client.call("ghost", "anything", wait_for_target=max_wait,
                                   on_waiting_for_target=notices)
        waited = time.monotonic() - started
        self.assertGreaterEqual(waited, max_wait)
        self.assertLessEqual(waited, max_wait + TIMING_SLACK)
        self.assertTrue(notices.waited)

    async def test_a_timeout_is_not_retried(self):
        received = await self._stub("slow")  # receives, never answers
        notices = _Notices(self, "slow")
        started = time.monotonic()
        with self.assertRaises(NatsTimeoutError):
            await self.client.call("slow", "write", timeout=0.2, wait_for_target=3,
                                   on_waiting_for_target=notices)
        self.assertLess(time.monotonic() - started, 0.2 + TIMING_SLACK)
        await asyncio.sleep(2 * FIRST_PAUSE)  # let a retry, if one were sent, arrive before counting
        self.assertEqual(len(received), 1, "the target received the call more than once")
        self.assertEqual(notices.waited, [])

    async def test_an_error_reply_is_not_retried(self):
        def reply(req):
            if req["op"] == "flood":
                return aether._overloaded_reply(req, 1, 1)
            return aether._refused_reply(req, aether.Refuse("insufficient_funds", "no"))

        received = await self._stub("account", reply)
        with self.assertRaises(aether.CallError) as refused:
            await self.client.call("account", "withdraw", wait_for_target=3)
        self.assertTrue(refused.exception.refused)
        with self.assertRaises(aether.CallError) as flooded:
            await self.client.call("account", "flood", wait_for_target=3)
        self.assertTrue(flooded.exception.overloaded)
        await asyncio.sleep(2 * FIRST_PAUSE)
        self.assertEqual([r["op"] for r in received], ["withdraw", "flood"])

    async def test_without_the_option_a_missing_target_fails_at_once(self):
        notices = _Notices(self, "ghost")
        started = time.monotonic()
        with self.assertRaises(NoRespondersError):
            await self.client.call("ghost", "anything", on_waiting_for_target=notices)
        self.assertLess(time.monotonic() - started, FIRST_PAUSE)
        self.assertEqual(notices.waited, [])

    async def test_ctx_carries_the_deadline_of_its_call_and_a_cast_none(self):
        for concurrency in (1, 2):
            with self.subTest(concurrency=concurrency):
                name = f"clock{concurrency}"
                await self._start_clock(name, concurrency)
                sent_ms = int(time.time() * 1000)
                seen = await self.client.call(name, "deadline", timeout=2)
                self.assertGreaterEqual(seen, sent_ms + 2000)
                self.assertLessEqual(seen, int(time.time() * 1000) + 2000)
        await self.client.cast("clock1", "observe")
        # One mailbox: the call below is handled after the cast.
        self.assertEqual(await self.client.call("clock1", "cast_deadline"), 0)

    async def test_a_wait_from_a_handler_ends_at_the_message_deadline(self):
        await self._start_clock("relay")
        relayed = await self.nc.subscribe("test.relayed", max_msgs=1)
        await self.nc.flush()
        caller_timeout = 0.5
        # The relay's own caller gives up after caller_timeout; how that call ends does not matter.
        try:
            await self.client.call("relay", "relay", timeout=caller_timeout)
        except NatsTimeoutError:
            pass
        msg = await relayed.next_msg(timeout=5)
        got = json.loads(msg.data)
        self.assertEqual(got["outcome"], "no_responders")
        # It gave up once no further attempt fit before the deadline.
        self.assertLessEqual(got["waited"], caller_timeout)

    async def test_a_wait_from_a_handler_reaches_a_target_before_the_message_deadline(self):
        # The deadline of the message being handled bounds the wait, it does not cancel it.
        await self._start_clock("fetcher")

        async def come_up():
            await asyncio.sleep(0.3)
            return await self._stub("booting", lambda req: aether._ok_reply(req, "up"))

        later = asyncio.create_task(come_up())
        try:
            # The fetcher's caller waits 2 s: ample for the target that comes up after 300 ms.
            got = await self.client.call("fetcher", "fetch", {"target": "booting"}, timeout=2)
            self.assertEqual(got, "up")
            self.assertEqual(len(await later), 1)
        finally:
            later.cancel()


class PausesTest(unittest.IsolatedAsyncioTestCase):
    async def test_pauses_double_up_to_a_second_and_the_last_attempt_ends_the_wait(self):
        wait = 2.8
        attempts = []

        async def attempt():
            attempts.append(time.monotonic())
            raise NoRespondersError()

        with self.assertRaises(NoRespondersError):
            await aether._call_waiting_for_target("ghost", wait, None, None, attempt)
        # Attempts at 0, 0.1, 0.3, 0.7, 1.5 and 2.5 s, then the last pause is cut to end with the wait.
        want = [0.1, 0.2, 0.4, 0.8, 1.0]
        self.assertEqual(len(attempts), len(want) + 2)
        for i, pause in enumerate(want):
            gap = attempts[i + 1] - attempts[i]
            self.assertGreaterEqual(gap, pause - 0.002)
            self.assertLessEqual(gap, pause + 0.15)
        last = attempts[-1] - attempts[0]
        self.assertGreaterEqual(last, wait - 0.01)
        self.assertLessEqual(last, wait + 0.15)

    async def test_a_coroutine_notification_is_awaited_and_what_it_raises_ends_the_call(self):
        events = []

        async def notify(_target, _waited):
            await asyncio.sleep(0.15)  # longer than the first pause: not awaiting it would show
            events.append("notified")

        async def attempt():
            events.append("attempt")
            raise NoRespondersError()

        with self.assertRaises(NoRespondersError):
            await aether._call_waiting_for_target("ghost", 0.4, None, notify, attempt)
        self.assertGreaterEqual(len(events), 3)
        self.assertEqual(events, ["attempt" if i % 2 == 0 else "notified" for i in range(len(events))])

        async def refuse(_target, _waited):
            raise RuntimeError("the console is gone")

        with self.assertRaisesRegex(RuntimeError, "the console is gone"):
            await aether._call_waiting_for_target("ghost", 1.0, None, refuse, attempt)

    def test_a_fractional_deadline_still_bounds_the_wait(self):
        self.assertEqual(aether._call_deadline({"deadline": 1700000000000.5}), 1700000000000.5)
        self.assertIsNone(aether._call_deadline({"deadline": True}))
        self.assertIsNone(aether._call_deadline({"deadline": 0}))
        self.assertIsNone(aether._call_deadline({}))


class FSMDeadlineTest(unittest.IsolatedAsyncioTestCase):
    async def test_fsm_call_carries_its_deadline_and_a_cast_and_a_timeout_none(self):
        seen = []

        def record(ev, d, ctx, nxt):
            seen.append(ctx._deadline)
            return aether.Outcome(next=nxt, data=d)

        defn = aether.FSM(
            name="clock",
            initial="idle",
            init=lambda ctx: 0,
            states={
                "idle": aether.State(on={"ping": aether.Reaction(fn=lambda ev, d, ctx: record(ev, d, ctx, "armed"))}),
                "armed": aether.State(timeout=aether.StateTimeout(after=0.03, op="tick"),
                                      on={"tick": aether.Reaction(fn=lambda ev, d, ctx: record(ev, d, ctx, "idle"))}),
            },
        )
        log = aether.Logger({"component": "test"}, level=40, fmt="json", write=lambda line: None)
        ctx = aether.Ctx(nats=None, name="clock", app="test", log=log)
        m = aether._Machine(defn, ctx, 0, log)
        deadline = int(time.time() * 1000) + 60_000

        await m.send(aether.Event(op="ping", payload={}, kind="call"),
                     {"id": "c-1", "op": "ping", "deadline": deadline}, lambda reply: None)
        self.assertEqual(seen, [deadline])
        await asyncio.sleep(0.1)  # the armed state's timeout fires: an event nobody waits for
        self.assertEqual(seen, [deadline, None])

        await m.send(aether.Event(op="ping", payload={}, kind="cast"),
                     {"id": "c-2", "op": "ping", "deadline": deadline}, None)
        self.assertEqual(seen[2], None)
        m.stop()


if __name__ == "__main__":
    unittest.main()
