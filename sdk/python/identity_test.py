"""Tests of identities as one thrall sees them, mirroring the Go SDK's identity_test.go,
internal/identity and the TS identity.test.ts. The server here lets everybody do everything, so what is
refused is refused by the SDK alone and a test can send what the server of a real node would never let
through; the two together are tested by internal/lord.

The bus tests spawn `nats-server` if present and skip otherwise, and need the nkeys package.

Run: uv run --with 'nats-py[nkeys]' -m unittest identity_test   (from sdk/python)
"""

import asyncio
import base64
import importlib.util
import json
import os
import random
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import uuid
from types import SimpleNamespace
from unittest import mock

import nats
from nats.errors import ConnectionClosedError, NoRespondersError

import aether

NATS_SERVER = shutil.which("nats-server")
HAS_NKEYS = importlib.util.find_spec("nkeys") is not None
SDK_DIR = os.path.dirname(os.path.abspath(__file__))
APP = "app"
SEED = "SU" + "A" * 56  # a key of zeros: the server of these tests does not ask for one
QUIET = aether.Logger(write=lambda _line: None)


def given(name, seed=SEED, **rights):
    """The environment the lord gives a thrall with an identity."""
    return {"AETHER_APP": APP, "AETHER_NAME": name, aether._ENV_NKEY: seed,
            aether._ENV_NKEY_STORAGE: seed,
            aether._ENV_RIGHTS: json.dumps({"calls": [], "spawn": False, "replay": False, **rights})}


class TakeIdentityTest(unittest.TestCase):
    def test_the_keys_are_taken_out_of_the_environment(self):
        keys = (aether._ENV_NKEY, aether._ENV_NKEY_STORAGE, aether._ENV_NKEY_KV)
        with mock.patch.dict(os.environ, {**given("me", calls=["memory"]), aether._ENV_NKEY_KV: SEED}):
            self.assertEqual(aether._take_identity().name, "me")
            for key in keys:
                self.assertNotIn(key, os.environ)
            self.assertIsNone(aether._take_identity())

    def test_an_identity_does_not_show_its_key(self):
        with mock.patch.dict(os.environ, given("me")):
            self.assertNotIn(SEED, repr(aether._take_identity()))

    def test_rights_that_cannot_be_read_stop_the_thrall(self):
        for rights in ("", "{", "[]", "null", '{"calls":[""]}', '{"calls":["a.b"]}'):
            with self.subTest(rights), mock.patch.dict(os.environ, {**given("me"), aether._ENV_RIGHTS: rights}):
                with self.assertRaisesRegex(RuntimeError, "AETHER_RIGHTS"):
                    aether._take_identity()
                self.assertNotIn(aether._ENV_NKEY, os.environ)
        # Go writes an empty list as null when it was never set.
        with mock.patch.dict(os.environ, {**given("me"), aether._ENV_RIGHTS: '{"calls":null}'}):
            with self.assertRaises(aether.NotAllowedError):
                aether._take_identity().check_call("call", APP, "memory", "find")

    def test_without_the_nkeys_package_the_thrall_says_what_is_missing(self):
        with mock.patch.dict(os.environ, given("me")), mock.patch.dict(sys.modules, {"nkeys": None}):
            with self.assertRaisesRegex(RuntimeError, r"nats-py\[nkeys\]"):
                aether._connect_kwargs("me", own=aether._take_identity())


class ConnectTest(unittest.IsolatedAsyncioTestCase):
    async def test_a_definition_named_otherwise_than_its_identity_does_not_start(self):
        with mock.patch.dict(os.environ, given("me")):
            with self.assertRaisesRegex(RuntimeError, 'calls itself "you" but the lord gave it the identity of "me"'):
                await aether._connect("nats://127.0.0.1:1", "you")


def message(op="find", kind="call", **more):
    return json.dumps({"v": 1, "id": "1", "kind": kind, "op": op, **more}).encode()


class OpenMessageTest(unittest.TestCase):
    SUBJECT = "aether.app.me.call.runner.find"

    def test_a_message_stands_by_its_subject(self):
        _, caller = aether._open_message(True, self.SUBJECT, message())
        self.assertEqual(str(caller), "runner")
        _, caller = aether._open_message(True, "aether.app.me.cast._operator.=", b'{"kind":"cast"}')
        self.assertTrue(caller.operator)

        bad = [message(kind="cast"), message(op="drop"), b'{"kind":"call"}', message(op=5), message(op=["find"]),
               b"{}", b"null", b"[]", b"1", b'"find"', b"{", b"\xff", b"[" * 200_000]
        for data in bad:
            with self.subTest(data[:40]), self.assertRaises(ValueError):
                aether._open_message(True, self.SUBJECT, data)
        with self.assertRaises(ValueError):
            aether._open_message(True, "aether.app.me.call", message())
        # With identities off nothing is checked and nobody is known.
        _, caller = aether._open_message(False, self.SUBJECT, message(op="drop"))
        self.assertIs(caller, aether.UNKNOWN_CALLER)

    def test_half_of_a_surrogate_pair_is_read_as_in_go(self):
        # JSON can carry half of a surrogate pair; Go and TS read it as U+FFFD.
        half = b'{"kind":"call","op":"\\ud800"}'
        _, caller = aether._open_message(True, "aether.app.me.call.runner.=EF=BF=BD", half)
        self.assertEqual(caller.name, "runner")
        with self.assertRaises(ValueError):
            aether._open_message(True, self.SUBJECT, half)

    def test_a_reply_goes_only_to_an_inbox_of_the_sender(self):
        for reply, ok in [("", True), ("_INBOX.id.runner.x", True), ("_INBOX.id.memory.x", False),
                          ("_INBOX.id.runner2.x", False), ("_INBOX.x", False),
                          ("aether.app.memory.call.me.drop", False), ("$JS.API.STREAM.DELETE.x", False)]:
            self.assertEqual(aether._may_answer(SimpleNamespace(subject=self.SUBJECT, reply=reply)), ok, reply)


class _Sub:
    """A subscription that has already received its messages."""

    def __init__(self, *msgs):
        self._msgs = msgs

    @property
    async def messages(self):
        for m in self._msgs:
            yield m


class ReadMailboxTest(unittest.IsolatedAsyncioTestCase):
    async def test_what_is_dropped_takes_no_place_and_a_full_mailbox_answers_the_sender_only(self):
        answered, taken = [], []
        mailbox = aether._Mailbox(aether._MailboxLimits(max=1), QUIET)

        def msg(reply, op="find"):
            async def respond(_data):
                answered.append(reply)
            return SimpleNamespace(subject="aether.app.me.call.runner.find", reply=reply, data=message(op), respond=respond)

        async def read(*msgs):
            await aether._read_mailbox(_Sub(*msgs), mailbox, QUIET, lambda e, m, letter: taken.append(letter),
                                       lambda e, letter: None, True)

        await read(msg("_INBOX.id.memory.x"), msg("_INBOX.id.runner.x", op="drop"))
        self.assertEqual((taken, mailbox.snapshot()["mailbox_depth"], answered), ([], 0, []))
        await read(msg("_INBOX.id.runner.x"))
        self.assertEqual([str(letter.caller) for letter in taken], ["runner"])
        # Full by now: the refusal must not go elsewhere either.
        await read(msg("_INBOX.id.memory.x"), msg("_INBOX.id.runner.x", op="drop"), msg("_INBOX.id.runner.y"))
        self.assertEqual((len(taken), answered), (1, ["_INBOX.id.runner.y"]))


# The witness reports on seen.<name> who sent each message it handled, and on init.<name> what its Ctx
# from init says and whether it or a program it starts can see the key.
WITNESS = """
import asyncio, json, os, random, subprocess
import aether

NAME, KIND = os.environ["AETHER_NAME"], os.environ["WITNESS_KIND"]
runs = 0

async def init(ctx):
    child = subprocess.run(["env"], capture_output=True, text=True).stdout
    await ctx.nats.publish("init." + NAME, json.dumps({"caller": str(ctx.caller), "known": ctx.caller.known,
        "key": "AETHER_NATS_NKEY" in os.environ or "AETHER_NATS_NKEY=" in child}).encode())
    return 0

async def see(ctx, op):
    global runs
    runs += 1
    await ctx.nats.publish("seen." + NAME, json.dumps(
        {"caller": str(ctx.caller), "runner": ctx.caller.is_("runner"), "op": op}).encode())

async def on_call(payload, state, ctx):
    await see(ctx, "work")
    return runs, state

async def on_cast(payload, state, ctx):
    await see(ctx, "work")
    return state

async def react(ev, data, ctx):
    await see(ctx, ev.op)
    return aether.Outcome(data=data, timeout=aether.StateTimeout(0.02, "tick") if ev.op == "work" else None)

async def on_event(ev, state, ctx):
    await see(ctx, ev.op)
    return state

async def serve(req, shared, ctx):
    await asyncio.sleep(random.random() * 0.03)
    return aether.text_response(200, str(ctx.caller))

if KIND == "fsm":
    aether.run_fsm(aether.def_fsm(NAME, "on", init, {"on": aether.State(
        on={"work": aether.Reaction(fn=react), "tick": aether.Reaction(fn=react)})}))
elif KIND == "event":
    aether.run_event(aether.def_event(NAME, {"w": aether.Handler(handle_event=on_event, init=init)}))
elif KIND == "web":
    aether.run(aether.def_web(name=NAME, init=init, serve=serve))
else:
    aether.run(aether.def_thrall(NAME, init, {"work": on_call}, {"work": on_cast}, idempotent=True))
"""


class _Witness:
    """A running witness and what it has reported."""

    def __init__(self, nc, name):
        self.nc, self.name, self.seen, self.init = nc, name, [], None

    async def send(self, verb, caller, op, envelope=None, reply=""):
        """Publish a message as the server would let it through from caller, with any envelope."""
        subject = {"call": aether._call_from, "cast": aether._cast_from}[verb](APP, self.name, caller, op)
        e = {"v": 1, "id": uuid.uuid4().hex, "kind": verb, "op": op, "payload": {}, **(envelope or {})}
        await self.nc.publish(subject, json.dumps(e).encode(), reply=reply)

    def callers(self, op="work"):
        return [s["caller"] for s in self.seen if s["op"] == op]


async def until(what, done, timeout=10.0):
    end = time.monotonic() + timeout
    while not done():
        if time.monotonic() > end:
            raise AssertionError(f"timed out waiting for {what}")
        await asyncio.sleep(0.01)


@unittest.skipUnless(NATS_SERVER and HAS_NKEYS, "nats-server not on PATH or the nkeys package missing")
class OnABusTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.store = tempfile.TemporaryDirectory()
        port = random.randint(24000, 24999)
        # Everybody is in one account here, which takes the requests for the state under their prefix too.
        # Reading across real accounts is in across_test.py.
        config = os.path.join(self.store.name, "nats.conf")
        with open(config, "w") as f:
            f.write(f'mappings: {{ "{aether._STATE_API}.>": "$JS.API.>" }}')
        self.server = subprocess.Popen([NATS_SERVER, "-c", config, "-js", "-a", "127.0.0.1", "-p", str(port), "-sd", self.store.name],
                                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(100):
            with socket.socket() as s:
                s.settimeout(0.2)
                if s.connect_ex(("127.0.0.1", port)) == 0:
                    break
            await asyncio.sleep(0.05)
        self.url = f"nats://127.0.0.1:{port}"
        self.nc = await nats.connect(self.url)  # somebody without an identity, who can send anything
        self.opened, self.thralls = [], []

    async def asyncTearDown(self):
        for p in self.thralls:
            p.terminate()
        for p in self.thralls:
            p.wait()
        for links in self.opened:
            links.ending = True
            for nc in {links.storage, links.app, links.bus} - {None}:
                await nc.close()
        await self.nc.close()
        self.server.terminate()
        self.server.wait()
        self.store.cleanup()

    async def as_(self, name, **rights):
        """Connect this process as the thrall name with the given rights."""
        with mock.patch.dict(os.environ, given(name, **rights)):
            links = await aether._connect(self.url, name)
        self.opened.append(links)
        return links.bus

    async def heard(self, subject):
        """Collect the messages that come on subject."""
        msgs = []

        async def on_msg(msg):
            msgs.append(msg)

        await self.nc.subscribe(subject, cb=on_msg)
        await self.nc.flush()
        return msgs

    async def witness(self, kind, name, durable=False, identity=True):
        w = _Witness(self.nc, name)

        async def on_seen(msg):
            w.seen.append(json.loads(msg.data))

        async def on_init(msg):
            w.init = json.loads(msg.data)

        await self.nc.subscribe("seen." + name, cb=on_seen)
        await self.nc.subscribe("init." + name, cb=on_init)
        if durable:
            await self.mailbox(name)
        await self.nc.flush()
        env = {**os.environ, "AETHER_APP": APP, "AETHER_NAME": name, **(given(name) if identity else {}),
               "AETHER_NATS_URL": self.url, "AETHER_LOG_LEVEL": "error", "WITNESS_KIND": kind,
               "PYTHONPATH": SDK_DIR + os.pathsep + os.environ.get("PYTHONPATH", "")}
        if durable:
            env["AETHER_DURABLE"] = "1"
        self.thralls.append(subprocess.Popen([sys.executable, "-c", WITNESS], env=env, stdout=subprocess.DEVNULL))
        prober = aether.Client(await self.as_("prober", calls=["*"]) if identity else self.nc, APP)
        with self.assertRaises(aether.CallError):
            await prober.call(name, "_ready_probe", wait_for_target=10)
        return w

    async def mailbox(self, name):
        await self.nc.jetstream().add_stream(
            name=aether._stream(APP, name), subjects=[aether._from_anyone(aether._sub_cast(APP, name))],
            retention="workqueue", storage="memory")
        await self.nc.jetstream().add_consumer(aether._stream(APP, name), durable_name=name, ack_policy="explicit")

    async def test_what_the_manifest_does_not_allow_fails_at_once_and_reaches_nobody(self):
        nc = await self.as_("strict", calls=["registry:describe"])
        client, ctx = aether.Client(nc, APP), aether.Ctx(nats=nc, name="strict", app=APP)
        everything = await self.heard("aether.>")
        started = time.monotonic()

        async def fold(_event, state):
            return state

        for attempt in (
            lambda: client.call("memory", "find"),
            lambda: client.call("registry", "unregister"),
            # wait_for_target is for a target that is not up yet, not for one that will never be allowed
            lambda: client.call("memory", "find", wait_for_target=5),
            lambda: client.call("registry", "describe", app="other"),
            lambda: client.cast("memory", "store"),
            lambda: client.cast("registry", "describe", app="other"),
            lambda: client.cast_confirmed("memory", "store"),
            lambda: ctx.start_child(aether.SpawnSpec(name="kid", cmd="true")),
            lambda: ctx.stop_child("kid"),
            lambda: aether.rebuild(ctx, 0, fold),
        ):
            with self.assertRaises(aether.NotAllowedError):
                await attempt()

        self.assertLess(time.monotonic() - started, 1)
        for conn in (nc, nc, self.nc, self.nc):  # the first flush of nats-py may overtake what it has buffered
            await conn.flush()
        self.assertEqual([m.subject for m in everything], [])

    async def test_the_subject_carries_the_sender_and_the_operation(self):
        nc = await self.as_("sender", calls=["memory"], spawn=True)
        client, ctx = aether.Client(nc, APP), aether.Ctx(nats=nc, name="sender", app=APP)
        everything = await self.heard("aether.>")

        await client.cast("memory", "a.b")
        for attempt in (client.call("memory", "find", timeout=0.1),
                        ctx.start_child(aether.SpawnSpec(name="kid", cmd="true", calls=["memory"], grants=["kv"],
                                                         event_log_use="audit"), timeout=0.1)):
            with self.assertRaises(asyncio.TimeoutError):
                await attempt
        await until("the messages", lambda: len(everything) == 3)

        self.assertEqual([m.subject for m in everything], [
            "aether.app.memory.cast.sender.a=2Eb", "aether.app.memory.call.sender.find", "aether._lord.ctl.sender"])
        for m in everything[1:]:
            self.assertTrue(m.reply.startswith("_INBOX.id.sender."), m.reply)
        spec = json.loads(everything[2].data)["payload"]
        self.assertEqual((spec["calls"], spec["grants"], spec["event_log_use"]), (["memory"], ["kv"], "audit"))

    async def test_a_confirmed_cast_is_deduplicated_for_each_sender_on_its_own(self):
        await self.mailbox("box")
        one, two = await self.as_("one", calls=["box"]), await self.as_("two", calls=["box"])
        for nc in (one, one, two):
            await aether.Client(nc, APP).cast_confirmed("box", "put", idempotency_key="order-42")
        info = await self.nc.jetstream().stream_info(aether._stream(APP, "box"))
        self.assertEqual(info.state.messages, 2)

    async def test_every_request_has_a_secret_inbox_all_on_one_subscription(self):
        nc, asked = await self.as_("asker", calls=["*"]), []

        async def echo(msg):
            asked.append(msg.reply)
            await msg.respond(msg.data)

        await self.nc.subscribe("echo", cb=echo)
        await self.nc.flush()
        # The first ones at once, so that they race for the subscription.
        replies = await asyncio.gather(*(aether._request(nc, "echo", str(i).encode(), 2) for i in range(50)))
        self.assertEqual([int(m.data) for m in replies], list(range(50)))
        self.assertEqual(len(nc._subs), 1)
        self.assertEqual(len(set(asked)), 50)
        for inbox in asked:
            self.assertRegex(inbox, re.compile(r"^_INBOX\.id\.asker\.[0-9a-f]{32}\.[0-9a-f]{32}$"))

    async def test_the_inboxes_of_the_library_carry_a_secret_of_the_connection(self):
        asked, secrets = await self.heard("$JS.API.>"), []
        for nc in (await self.as_("reader"), await self.as_("reader")):
            asked.clear()
            js = nc.jetstream()
            await js.add_stream(name="inboxes", subjects=["inboxes"])
            sub = await js.pull_subscribe("inboxes", durable="reader")
            with self.assertRaises(asyncio.TimeoutError):
                await sub.fetch(1, timeout=0.2)
            await until("the fetch", lambda: any(m.subject.startswith("$JS.API.CONSUMER.MSG.NEXT.") for m in asked))

            found = {re.sub(r"^_INBOX\.id\.reader\.([0-9a-f]{32})\..+$", r"\1", m.reply) for m in asked}
            self.assertEqual(len(found), 1, found)
            secrets += found
            self.assertRegex(secrets[-1], r"^[0-9a-f]{32}$")
        self.assertNotEqual(*secrets)
        self.assertNotIn("inbox_prefix", aether._connect_kwargs("reader"))

    async def test_a_message_the_library_cannot_read_does_not_end_the_connection(self):
        nc = await self.as_("listener")
        got = []

        async def receive(msg):
            got.append((msg.data, msg.headers))

        await nc.subscribe("odd", cb=receive)
        await nc.flush()
        reader, writer = await asyncio.open_connection(*self.url.removeprefix("nats://").split(":"))
        writer.write(b'CONNECT {"verbose":false,"headers":true}\r\n')
        for headers in (b"N", b"NATS/1.0", b"\x00\xff\xfe", b"NATS/1.0 \xff\xff\xff\r\n\r\n"):
            writer.write(b"HPUB odd %d %d\r\n%s1\r\n" % (len(headers), len(headers) + 1, headers))
        writer.write(b"PUB odd \xff\xfe 1\r\n2\r\nHPUB odd 18 19\r\nNATS/1.0\r\na: b\r\n\r\n3\r\n")
        await writer.drain()
        await until("the messages", lambda: len(got) == 6)
        self.assertEqual(got, [(b"1", None)] * 4 + [(b"2", None), (b"3", {"a": "b"})])
        writer.close()

    async def test_only_the_first_reply_counts(self):
        nc = await self.as_("twice", calls=["*"])

        async def double(msg):
            await msg.respond(b"first")
            await msg.respond(b"second")

        await self.nc.subscribe("double", cb=double)
        await self.nc.flush()
        for _ in range(2):
            self.assertEqual((await aether._request(nc, "double", b"", 2)).data, b"first")

    async def test_a_request_fails_as_one_of_the_library_does(self):
        nc = await self.as_("unlucky", calls=["*"])
        await self.heard("silence")
        with self.assertRaises(NoRespondersError):
            await aether._request(nc, "nowhere", b"", 5)
        with self.assertRaises(nats.errors.TimeoutError):
            await aether._request(nc, "silence", b"", 0.1)

        started = time.monotonic()
        waiting = asyncio.create_task(aether._request(nc, "silence", b"", 10))
        await asyncio.sleep(0.05)
        await nc.close()
        with self.assertRaises(ConnectionClosedError):
            await waiting
        self.assertLess(time.monotonic() - started, 2)
        with self.assertRaises(ConnectionClosedError):
            await aether._request(nc, "silence", b"", 10)

    async def test_the_handler_learns_who_sent_the_message(self):
        # And what does not stand by its subject never reaches it, in every kind of thrall.
        for kind, verb, durable in [("thrall", "call", False), ("thrall", "cast", False), ("thrall", "cast", True),
                                    ("fsm", "call", False), ("fsm", "cast", True),
                                    ("event", "cast", False), ("event", "cast", True)]:
            with self.subTest(kind=kind, verb=verb, durable=durable):
                w = await self.witness(kind, f"{kind}-{verb}-{durable}", durable)
                self.assertEqual(w.init, {"caller": "unknown", "known": False, "key": False})

                await w.send(verb, "runner", "work", reply="_INBOX.id.runner.x" if verb == "call" else "")
                await w.send(verb, "runner", "status", {"op": "work"})  # allowed status, runs work
                await w.send(verb, "runner", "work", {"kind": "cast" if verb == "call" else "call"})
                await w.send(verb, "runner", "work", {"op": "\ud800"})
                # What the envelope says of its sender counts for nothing.
                await w.send(verb, "runner", "work", {"from": "memory"})
                if not durable:
                    await w.send(verb, "runner", "work", reply="_INBOX.id.memory.x")
                await w.send(verb, "_operator", "work")

                await until("the operator's message", lambda: "_operator" in w.callers())
                self.assertEqual(w.callers(), ["runner", "runner", "_operator"])
                self.assertEqual([s["runner"] for s in w.seen if s["op"] == "work"], [True, True, False])
                if kind == "fsm":  # a timer is the machine's own event: nobody sent it
                    await until("the state timeout", lambda: w.callers("tick"))
                    self.assertEqual(set(w.callers("tick")), {"unknown"})

    async def test_an_idempotency_key_belongs_to_its_caller(self):
        w = await self.witness("thrall", "keyed")
        one, two = [aether.Client(await self.as_(n, calls=["*"]), APP) for n in ("runner", "memory")]

        self.assertEqual(await one.call("keyed", "work", idempotency_key="order-42"), 1)
        self.assertEqual(await one.call("keyed", "work", idempotency_key="order-42"), 1)  # the cached reply
        self.assertEqual(await two.call("keyed", "work", idempotency_key="order-42"), 2)  # another operation
        await one.cast("keyed", "work", idempotency_key="order-42")  # the same key as the call: skipped
        await one.cast("keyed", "work", idempotency_key="order-43")
        await until("the first cast", lambda: len(w.seen) == 3)
        await two.cast("keyed", "work", idempotency_key="order-43")
        await until("the second cast", lambda: len(w.seen) == 4)
        self.assertEqual(w.callers(), ["runner", "memory", "runner", "memory"])

    async def test_a_thrall_that_serves_calls_concurrently_tells_the_caller_of_each(self):
        await self.witness("web", "web")
        names = [f"caller{i}" for i in range(10)]
        clients = [aether.Client(await self.as_(n, calls=["web"]), APP) for n in names]
        answers = await asyncio.gather(*(c.call("web", "http_request", {"method": "GET", "path": "/"}) for c in clients))
        self.assertEqual([base64.b64decode(a["body"]).decode() for a in answers], names)

    async def test_without_identities_nobody_is_known(self):
        w = await self.witness("thrall", "plain", identity=False)
        await aether.Client(self.nc, APP).call("plain", "work")
        await until("the call", lambda: w.seen)
        self.assertEqual(w.seen, [{"caller": "unknown", "runner": False, "op": "work"}])


if __name__ == "__main__":
    unittest.main()
