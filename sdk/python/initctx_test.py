"""Tests of the Ctx passed to init, which a thrall may keep for work of its own, mirroring the Go SDK's
initctx_test.go. What they pin is that it belongs to no message: whatever the thrall is handling or has
handled, a call through the kept Ctx waits as long as it was asked to and carries a trace of its own.
And the other way round: the Ctx of a handler belongs to its message for good. They spawn `nats-server`
if present and skip otherwise; CI installs it.

Run: uv run --with nats-py -m unittest initctx_test   (from sdk/python)
"""

import asyncio
import json
import os
import random
import shutil
import socket
import subprocess
import sys
import tempfile
import unittest

import nats

import aether

NATS_SERVER = shutil.which("nats-server")
SDK_DIR = os.path.dirname(os.path.abspath(__file__))
APP = "ae"

# The keeper keeps the Ctx from its init and that of every "work" message it handles, and reports and
# uses them when asked on keeper.<name>, a subject outside its mailbox. A message with hold set is
# handled until a message comes on release.<name>. It runs as a process of its own, as a thrall does.
KEEPER_THRALL = """
import asyncio, json, os, time
import aether

NAME, KIND = os.environ["AETHER_NAME"], os.environ["KEEPER_KIND"]
kept = []
released = asyncio.Event()

async def init(ctx):
    ctx.site = "north"  # an attribute of the thrall's own
    kept.append(ctx)

    async def release(_msg):
        released.set()

    async def use(msg):
        ask = json.loads(msg.data)
        if ask["of"] >= len(kept):
            return await msg.respond(b"null")
        ctx, send = kept[ask["of"]], ask.get("send")
        report = {"trace": ctx.trace, "msg_id": ctx.msg_id, "site": getattr(ctx, "site", None)}
        started = time.monotonic()
        try:
            if send == "cast":
                await ctx.cast("sink", "note")
            elif send == "cast_confirmed":
                await ctx.cast_confirmed("sink", "note")
            elif send == "call":
                await ctx.call("oracle", "ask")
            elif send == "wait":
                await ctx.call("ghost", "anything", wait_for_target=1)
        except Exception as ex:
            report["error"] = type(ex).__name__
        report["took"] = time.monotonic() - started
        await msg.respond(json.dumps(report).encode())

    await ctx.nats.subscribe("release." + NAME, cb=release)
    await ctx.nats.subscribe("keeper." + NAME, cb=use)
    return 0

async def work(payload, ctx):
    kept.append(ctx)
    if (payload or {}).get("hold"):
        await released.wait()

async def on_call(payload, state, ctx):
    await work(payload, ctx)
    return None, state

async def on_cast(payload, state, ctx):
    await work(payload, ctx)
    return state

async def react(ev, data, ctx):
    await work(ev.payload, ctx)
    return aether.Outcome(data=data)

async def on_event(ev, state, ctx):
    await work(ev.payload, ctx)
    return state

if KIND == "fsm":
    aether.run_fsm(aether.def_fsm(NAME, "on", init, {"on": aether.State(on={"work": aether.Reaction(fn=react)})}))
elif KIND == "event":
    aether.run_event(aether.def_event(NAME, {"keeper": aether.Handler(handle_event=on_event, init=init)}))
else:
    aether.run(aether.ThrallDef(name=NAME, init=init, handle_call={"work": on_call}, handle_cast={"work": on_cast},
                                _concurrency=2 if KIND == "pool" else 1))
"""


class _Keeper:
    """A running keeper, as the test drives it."""

    def __init__(self, nc, name: str, verb: str) -> None:
        self.nc, self.name, self.verb = nc, name, verb
        self.client = aether.Client(nc, APP)

    async def work(self, trace: str, hold: bool = False, timeout: float = 2.0) -> None:
        """Send one message to handle; a call is given timeout to be answered."""
        if self.verb == "call":
            await self.client.call(self.name, "work", {"hold": hold}, timeout=timeout, trace=trace)
        else:
            await self.client.cast(self.name, "work", {"hold": hold}, trace=trace)

    async def ctx(self, of: int, send: str | None = None) -> dict:
        """Report on the Ctx from init (0) or on that of the n-th message, once it is being handled,
        and send through it when told how."""
        for _ in range(100):
            report = await self._ask(of)
            if report is not None:
                return await self._ask(of, send) if send else report
            await asyncio.sleep(0.02)
        raise AssertionError(f"{self.name} did not get to message {of}")

    async def release(self) -> None:
        await self.nc.publish("release." + self.name, b"")

    async def _ask(self, of: int, send: str | None = None) -> dict | None:
        ask = json.dumps({"of": of, "send": send}).encode()
        return json.loads((await self.nc.request("keeper." + self.name, ask, timeout=5)).data)


# Every kind of thrall that handles messages one at a time, and how "work" is sent to it: an event
# manager takes casts only.
SERIALIZED = [("thrall", "call"), ("thrall", "cast"), ("fsm", "call"), ("event", "cast")]


@unittest.skipUnless(NATS_SERVER, "nats-server not on PATH")
class InitCtxTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.store = tempfile.TemporaryDirectory()
        port = random.randint(23000, 23999)
        self.server = subprocess.Popen([NATS_SERVER, "-js", "-a", "127.0.0.1", "-p", str(port), "-sd", self.store.name],
                                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(100):
            with socket.socket() as s:
                s.settimeout(0.2)
                if s.connect_ex(("127.0.0.1", port)) == 0:
                    break
            await asyncio.sleep(0.05)
        self.url = f"nats://127.0.0.1:{port}"
        self.nc = await nats.connect(self.url)
        self.thralls = []
        # The sink is a durable thrall that does not run: its mailbox takes confirmed casts.
        await self.nc.jetstream().add_stream(name=aether._stream(APP, "sink"), subjects=[aether._sub_cast(APP, "sink")],
                                             retention="workqueue", storage="memory")

    async def asyncTearDown(self):
        for p in self.thralls:
            p.terminate()
        for p in self.thralls:
            p.wait()
        await self.nc.close()
        self.server.terminate()
        self.server.wait()
        self.store.cleanup()

    async def _keeper(self, kind: str, verb: str) -> _Keeper:
        name = f"{kind}-{verb}"
        env = {**os.environ, "AETHER_NATS_URL": self.url, "AETHER_APP": APP, "AETHER_NAME": name,
               "AETHER_LOG_LEVEL": "error", "KEEPER_KIND": kind,
               "PYTHONPATH": SDK_DIR + os.pathsep + os.environ.get("PYTHONPATH", "")}
        self.thralls.append(subprocess.Popen([sys.executable, "-c", KEEPER_THRALL], env=env, stdout=subprocess.DEVNULL))
        keeper = _Keeper(self.nc, name, verb)
        # Up once its call subject answers, be it with an error: an event manager takes no calls.
        with self.assertRaises(aether.CallError):
            await keeper.client.call(name, "_ready_probe", wait_for_target=10)
        return keeper

    async def _inbox(self, subject: str, reply: bool = False):
        """Record the envelopes that reach subject in a queue, answering them when reply is set."""
        seen: asyncio.Queue = asyncio.Queue()

        async def handle(msg):
            e = json.loads(msg.data)
            if reply:
                await msg.respond(json.dumps(aether._ok_reply(e, None)).encode())
            await seen.put(e)

        await self.nc.subscribe(subject, cb=handle)
        await self.nc.flush()
        return seen

    async def test_init_ctx_waits_for_a_target_in_full(self):
        # After a call long past its deadline. Only calls have one.
        for kind, verb in [k for k in SERIALIZED if k[1] == "call"]:
            with self.subTest(kind=kind, verb=verb):
                keeper = await self._keeper(kind, verb)
                await keeper.work("t-work", timeout=0.3)
                await keeper.ctx(1)  # handled
                await asyncio.sleep(0.3)  # its deadline is over for certain

                report = await keeper.ctx(0, "wait")
                self.assertEqual(report["error"], "NoRespondersError")
                self.assertGreaterEqual(report["took"], 0.99)  # a sleep may end a moment early

    async def test_init_ctx_carries_nothing_of_the_message_being_handled(self):
        casts = await self._inbox(aether._sub_cast(APP, "sink"))
        for kind, verb in SERIALIZED:
            with self.subTest(kind=kind, verb=verb):
                keeper = await self._keeper(kind, verb)
                handled = asyncio.create_task(keeper.work("t-work", hold=True))
                await keeper.ctx(1)  # the handler is running

                traces = []
                try:
                    for _ in range(2):
                        report = await keeper.ctx(0, "cast")
                        self.assertEqual((report["trace"], report["msg_id"]), ("", ""))
                        traces.append((await asyncio.wait_for(casts.get(), 2))["trace"])
                finally:
                    await keeper.release()
                    await handled
                self.assertTrue(traces[0])
                self.assertNotIn("t-work", traces)
                self.assertNotEqual(traces[0], traces[1])

    async def test_a_handlers_ctx_stays_with_its_message(self):
        casts = await self._inbox(aether._sub_cast(APP, "sink"))
        calls = await self._inbox(aether._sub_call(APP, "oracle"), reply=True)
        for kind, verb in SERIALIZED:
            with self.subTest(kind=kind, verb=verb):
                keeper = await self._keeper(kind, verb)
                await keeper.work("t-first")
                first = await keeper.ctx(1)
                await keeper.work("t-second")
                self.assertEqual((await keeper.ctx(2))["trace"], "t-second")

                for send, received in (("cast", casts), ("cast_confirmed", casts), ("call", calls)):
                    report = await keeper.ctx(1, send)
                    self.assertNotIn("error", report)
                    self.assertEqual((report["trace"], report["msg_id"]), ("t-first", first["msg_id"]))
                    self.assertEqual((await asyncio.wait_for(received.get(), 2))["trace"], "t-first")

    async def test_handlers_get_what_init_left_in_its_ctx(self):
        # An attribute init added, which a copy of the declared fields alone would lose.
        for kind, verb in [*SERIALIZED, ("pool", "call")]:
            with self.subTest(kind=kind, verb=verb):
                keeper = await self._keeper(kind, verb)
                await keeper.work("t-work")
                self.assertEqual((await keeper.ctx(1))["site"], "north")


class _RecordingNats:
    """Just enough of a connection to see what a cast publishes."""

    def __init__(self) -> None:
        self.traces = []

    async def publish(self, _subject, data, **_kwargs) -> None:
        self.traces.append(json.loads(data)["trace"])


class WrappedSenderTest(unittest.IsolatedAsyncioTestCase):
    async def test_a_method_init_wrapped_is_what_handlers_get(self):
        # The original it calls belongs to the Ctx from init, so what it sends has a fresh trace.
        nc = _RecordingNats()
        init_ctx = aether.Ctx(nats=nc, name="wrapper", app=APP)
        original, counted = init_ctx.cast, []

        async def counting(target, op, payload=None):
            counted.append(target)
            await original(target, op, payload)

        init_ctx.cast = counting
        await init_ctx._for_message("t-work").cast("sink", "note")
        self.assertEqual(counted, ["sink"])
        self.assertNotEqual(nc.traces, ["t-work"])
        self.assertTrue(nc.traces[0])


if __name__ == "__main__":
    unittest.main()
