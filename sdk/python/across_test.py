"""Tests of a thrall whose streams are in another account, as they are with identities on. The server here is
divided the way internal/ether/accounts.go divides the embedded one. They mirror the Go SDK's across_test.go
and the TS across.test.ts.

They spawn `nats-server` if present and skip otherwise, and need the nkeys package.

Run: uv run --with 'nats-py[nkeys]' -m unittest across_test   (from sdk/python)
"""

import asyncio
import importlib.util
import json
import os
import random
import secrets
import shutil
import socket
import subprocess
import tempfile
import time
import unittest
from unittest import mock

import nats
from nats.js.errors import KeyNotFoundError

import aether

NATS_SERVER = shutil.which("nats-server")
HAS_NKEYS = importlib.util.find_spec("nkeys") is not None
HAS_AIOHTTP = importlib.util.find_spec("aiohttp") is not None
APP = "app"
STREAM = aether._stream(APP, "me")
LOG = aether._stream_evt(APP, "me")
EVENTS = aether._sub_evt(APP, "me")
CASTS = aether._from_anyone(aether._sub_cast(APP, "me"))
CAST = aether._cast_from(APP, "me", "other", "op")
QUIET = aether.Logger(write=lambda _line: None)
KEYS = {}  # account -> (seed, public key)


def new_key():
    """An nkey of a user: its seed and its public key."""
    import nkeys

    seed = bytes(nkeys.encode_seed(secrets.token_bytes(32), nkeys.PREFIX_BYTE_USER))
    return seed.decode(), nkeys.from_seed(bytearray(seed)).public_key.decode()


def _config():
    """The configuration of a server with the accounts of internal/ether/accounts.go."""
    counts = f"$KV.{aether._DELIVERY_BUCKET}.{APP}.*.*"
    ledger = f"KV_{aether._DELIVERY_BUCKET}"
    bus = ["$JS.API.STREAM.INFO.*", aether._sub_evt(APP, "*"), CASTS]
    storage = ["$JS.API.STREAM.INFO.*", "$JS.API.DIRECT.GET.*", "$JS.API.CONSUMER.INFO.*.*",
               "$JS.API.CONSUMER.MSG.NEXT.*.*", "$JS.ACK.>", f"$JS.API.DIRECT.GET.{ledger}.>", counts]

    def exports():
        for subject in dict.fromkeys(bus + storage):
            streamed = ", response_type: stream" if subject == "$JS.API.DIRECT.GET.*" else ""
            yield f'{{ service: "{subject}"{streamed} }}'

    def imports(subjects):
        for subject in subjects:
            to = subject.replace("$JS.API", aether._STATE_API)
            yield f'{{ service: {{ account: STATE, subject: "{subject}" }}, to: "{to}" }}'
        if counts in subjects:  # where nats-py writes to KV depends on its version, see accounts.go
            yield f'{{ service: {{ account: STATE, subject: "{counts}" }}, to: "{aether._STATE_API}.{counts}" }}'

    def user(account):
        return f"users: [{{ nkey: {KEYS[account][1]} }}]"

    newline = "\n"
    return f"""accounts {{
      STATE {{ jetstream: enabled, users: [{{ user: lord, password: test }}]
        exports: [ {newline.join(exports())} ] }}
      BUS {{ {user("bus")}, imports: [ {newline.join(imports(bus))} ] }}
      STORAGE {{ {user("storage")}, imports: [ {newline.join(imports(storage))} ] }}
      KV {{ jetstream: enabled, {user("kv")} }}
    }}"""


async def _collect(event, events):
    return [*events, event]


@unittest.skipUnless(NATS_SERVER and HAS_NKEYS, "nats-server not on PATH or the nkeys package missing")
class AcrossAccountsTest(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        KEYS.update({account: new_key() for account in ("bus", "storage", "kv")})
        cls.store = tempfile.TemporaryDirectory()
        port = random.randint(26000, 26999)
        config = os.path.join(cls.store.name, "nats.conf")
        with open(config, "w") as f:
            f.write(_config())
        cls.server = subprocess.Popen(
            [NATS_SERVER, "-c", config, "-js", "-a", "127.0.0.1", "-p", str(port), "-sd", cls.store.name],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(100):
            with socket.socket() as s:
                s.settimeout(0.2)
                if s.connect_ex(("127.0.0.1", port)) == 0:
                    break
            time.sleep(0.05)
        cls.url = f"nats://127.0.0.1:{port}"

    @classmethod
    def tearDownClass(cls):
        cls.server.terminate()
        cls.server.wait()
        cls.store.cleanup()

    async def asyncSetUp(self):
        self.lord = await nats.connect(self.url, user="lord", password="test")  # in the account of the state
        self.js = self.lord.jetstream()
        await self.js.create_key_value(bucket=aether._DELIVERY_BUCKET, storage="memory", direct=True)
        await self.js.add_stream(name=STREAM, subjects=[CASTS], retention="workqueue", storage="memory")
        await self.js.add_consumer(STREAM, durable_name="me", ack_policy="explicit")
        await self.js.add_stream(name=LOG, subjects=[EVENTS], storage="memory", allow_direct=True)
        self.lost = []  # the connections "me" reported as closed for good
        self.links = await self.connect("storage", "kv")
        self.ctx = aether.Ctx(nats=self.links.app, name="me", app=APP, log=QUIET)

    async def asyncTearDown(self):
        if not self.links.bus.is_closed:
            await self.links.drain()
        for name in (STREAM, LOG, f"KV_{aether._DELIVERY_BUCKET}"):
            await self.js.delete_stream(name)
        await self.lord.close()

    async def connect(self, *further, **seeds):
        """Connect the thrall "me" with the key to the bus and those to the further accounts."""
        keys = {aether._NKEY_OF_ACCOUNT[a]: seeds.get(a, KEYS[a][0]) for a in ("bus", *further)}
        with mock.patch.dict(os.environ, {"AETHER_APP": APP, "AETHER_NAME": "me", **keys,
                                          aether._ENV_RIGHTS: '{"calls":["me"],"replay":true}'}):
            return await aether._connect(self.url, "me", lost=lambda account, _reason: self.lost.append(account))

    async def store_in(self, subject, *data):
        for d in data:
            await self.js.publish(subject, str(d).encode())

    async def puller(self):
        puller = await aether._Puller(self.links.storage, STREAM, "me").open()
        self.addAsyncCleanup(puller.close)
        return puller

    async def replayed(self, idle=2.0):
        return await aether._replay_directly(self.links.storage, LOG, [], _collect, idle)

    # --- the mailbox ---

    async def test_every_cast_arrives_once_and_in_order_empty_ones_among_them(self):
        # An empty cast is a cast like any other: nothing behind it is lost on the way between the accounts.
        sent = [text for i in range(100) for text in (str(i), "")]
        await self.store_in(CAST, *sent)
        puller, got = await self.puller(), []
        while len(got) < len(sent):
            msgs = await puller.fetch(128, 2)
            self.assertTrue(0 < len(msgs) <= 128)
            for m in msgs:
                got.append(m.data.decode())
                self.assertEqual(m.subject, CAST)
                await m.ack_sync()
        self.assertEqual(got, sent)
        info = await self.js.consumer_info(STREAM, "me")
        self.assertEqual((info.num_pending, info.num_ack_pending, info.num_redelivered), (0, 0, 0))

    async def test_a_fetch_waits_for_the_first_cast_and_gives_up_in_time(self):
        puller = await self.puller()
        started = time.monotonic()
        self.assertEqual(await puller.fetch(10, 0.3), [])
        self.assertGreater(time.monotonic() - started, 0.2)

        async def late():
            await asyncio.sleep(0.2)
            await self.store_in(CAST, "late")

        storing = asyncio.create_task(late())
        started = time.monotonic()
        self.assertEqual([m.data for m in await puller.fetch(10, 5)], [b"late"])
        self.assertLess(time.monotonic() - started, 2)
        await storing

    async def test_a_fetch_ends_at_the_limit_of_unacknowledged_casts(self):
        # The consumer hands out no more than max_ack_pending messages, though it says that others wait.
        await self.js.add_consumer(STREAM, durable_name="me", ack_policy="explicit", max_ack_pending=3)
        await self.store_in(CAST, 1, 2, 3, 4, 5)
        started = time.monotonic()
        self.assertEqual([m.data for m in await (await self.puller()).fetch(10, 3)], [b"1", b"2", b"3"])
        self.assertLess(time.monotonic() - started, 1)

    async def test_a_fetch_from_a_consumer_that_is_gone_fails(self):
        await self.js.delete_consumer(STREAM, "me")
        with self.assertRaisesRegex(RuntimeError, "refused to deliver"):
            await (await self.puller()).fetch(10, 1)

    async def test_the_durable_reader_handles_what_it_finds_and_acknowledges_it(self):
        sent = list(range(300))
        await self.store_in(CAST, *(json.dumps({"v": 1, "kind": "cast", "op": "op", "payload": n}) for n in sent))
        mailbox = aether._Mailbox(aether._MailboxLimits.from_env(), QUIET)
        got = []

        async def on_cast(e, letter, _ack_sync):
            self.assertEqual(str(letter.caller), "other")
            got.append(e["payload"])
            mailbox.release(letter)

        reading = asyncio.create_task(
            aether._DurableConsumer(self.links.storage, APP, "me", mailbox, QUIET, on_cast).run())
        end = time.monotonic() + 5
        while len(got) < len(sent) and time.monotonic() < end:
            await asyncio.sleep(0.01)
        mailbox.close()
        await reading
        self.assertEqual(got, sent)
        # The reader does not wait for the server to take its acknowledgements in.
        end = time.monotonic() + 5
        while (left := (await self.js.stream_info(STREAM)).state.messages) and time.monotonic() < end:
            await asyncio.sleep(0.01)
        self.assertEqual(left, 0)

    async def test_the_starts_of_a_cast_are_counted_in_the_state(self):
        ledger = await aether._DeliveryLedger.open(aether._jetstream(self.links.storage), APP, "me", 3, QUIET)
        self.assertEqual(await ledger.starts(7), 0)
        self.assertTrue(await ledger.record(7, 1))
        self.assertEqual(await ledger.starts(7), 1)
        kv = await self.js.key_value(aether._DELIVERY_BUCKET)
        self.assertEqual((await kv.get(f"{APP}.me.7")).value, b"1")
        await ledger.forget(7)
        with self.assertRaises(KeyNotFoundError):
            await kv.get(f"{APP}.me.7")

    # --- the event log ---

    async def test_a_log_is_replayed_whole_whatever_was_deleted_from_it(self):
        self.assertEqual(await self.replayed(), [])
        events = list(range(1, 2 * aether._REPLAY_BATCH + 11))
        await self.store_in(EVENTS, *events)
        self.assertEqual(await self.replayed(), events)

        deleted = [events[-1], aether._REPLAY_BATCH + 1, 5, 1]  # events and sequences are the same numbers
        for seq in deleted:
            await self.js.delete_msg(LOG, seq)
        self.assertEqual(await self.replayed(), [n for n in events if n not in deleted])

    async def test_a_log_purged_during_its_replay_is_at_its_end(self):
        await self.store_in(EVENTS, *range(1000))

        async def fold(_event, n):
            if n == 0:
                await self.js.purge_stream(LOG)
            return n + 1

        self.assertGreater(await aether._replay_directly(self.links.storage, LOG, 0, fold, 2), 0)
        self.assertEqual(await self.replayed(), [])

    async def test_events_larger_than_a_batch_holds_come_in_more_of_them(self):
        large = "x" * (900 * 1024)
        await self.store_in(EVENTS, *[json.dumps(large)] * 20)
        self.assertEqual([len(e) for e in await self.replayed()], [len(large)] * 20)

    async def test_a_lost_event_is_noticed(self):
        # An event that did not arrive must not be passed over, whether others follow it in the batch or not.
        batch = aether._REPLAY_BATCH
        await self.store_in(EVENTS, *range(1, batch + 11))
        receive = aether._Inbox._receive
        for what, lost in {"none": 0, "first": 1, "in a batch": 7, "last of a batch": batch, "last": batch + 10}.items():
            async def lose(inbox, msg, lost=str(lost)):
                if (msg.headers or {}).get("Nats-Sequence") != lost:
                    await receive(inbox, msg)

            with self.subTest(what), mock.patch.object(aether._Inbox, "_receive", lose):
                replay = self.replayed(idle=0.3)
                if lost == 0:
                    self.assertEqual(len(await replay), batch + 10)
                    continue
                with self.assertRaises(aether.ReplayIncomplete):
                    await replay

    async def test_a_replay_whose_connection_ends_fails(self):
        await self.store_in(EVENTS, *range(1000))

        async def fold(_event, n):
            # Within the first batch: the events of that one may be here already, those of the next cannot be.
            if n == 100:
                await self.links.storage.close()
            return n + 1

        with self.assertRaises(aether.ReplayIncomplete):
            await aether._replay_directly(self.links.storage, LOG, 0, fold, 0.5)
        await self.links.drain()  # the thrall still ends in order, its last replies sent
        self.assertTrue(self.links.bus.is_closed)

    async def test_an_event_stored_with_headers_of_the_servers_names_is_replayed_like_any_other(self):
        # The server adds its headers to those an event was stored with.
        stored = [["Status", "404"], ["Status", "204"], ["Status", "500"], ["Description", "x"],
                  ["Nats-Sequence", "77"], ["Nats-Sequence", "x"], ["Nats-Last-Sequence", "7"], ["Nats-Num-Pending", "0"]]
        for name, value in stored:
            await self.js.publish(EVENTS, json.dumps([name, value]).encode(), headers={name: value})
        self.assertEqual(await self.replayed(), stored)

    # --- the connections of a thrall ---

    async def test_a_thrall_appends_replays_and_casts_with_confirmation_as_it_always_has(self):
        await self.ctx.append({"n": 1})
        await self.ctx.append({"n": 2}, dedup_key="k")
        with self.assertRaises(aether.DuplicateAppend):
            await self.ctx.append({"n": 2}, dedup_key="k", reject_duplicate=True)
        self.assertEqual(await aether.rebuild(self.ctx, 0, lambda event, total: total + event["n"]), 3)
        await self.ctx.cast_confirmed("me", "op")
        self.assertEqual((await self.js.stream_info(STREAM)).state.messages, 1)

    async def test_with_the_kv_grant_ctx_nats_leads_to_the_jetstream_of_the_app(self):
        kv = await self.ctx.nats.jetstream().create_key_value(bucket="settings", storage="memory")
        await kv.put("k", b"v")
        self.assertEqual((await kv.get("k")).value, b"v")
        self.assertNotIn("KV_settings", [s.config.name for s in await self.js.streams_info()])

    async def test_without_further_keys_there_is_one_connection_and_nothing_to_read(self):
        plain = await self.connect()
        self.assertIs(plain.app, plain.bus)
        with self.assertRaisesRegex(aether.NoStorageError, "no connection to its streams"):
            await aether.rebuild(aether.Ctx(nats=plain.app, name="me", app=APP, log=QUIET), 0, lambda _e, n: n)
        await plain.drain()
        self.assertTrue(plain.bus.is_closed)

    async def test_a_client_over_ctx_nats_of_a_thrall_with_the_kv_grant_reaches_the_others(self):
        # Calls and casts do not go over the connection such a thrall finds in its Ctx.
        self.assertIsNot(self.ctx.nats, self.links.bus)
        await aether.Client(self.ctx.nats, APP).with_(trace="t").cast_confirmed("me", "op")
        self.assertEqual((await self.js.stream_info(STREAM)).state.messages, 1)

    @unittest.skipUnless(HAS_AIOHTTP, "the aiohttp package missing")
    async def test_an_sse_stream_of_a_thrall_with_the_kv_grant_hears_the_events(self):
        from aiohttp import web
        from aiohttp.test_utils import TestClient, TestServer

        sse = aether.SSEStream(self.ctx)
        http = web.Application()
        http.router.add_get("/", lambda request: sse.serve_client(request, "test.site.evt"))
        async with TestClient(TestServer(http)) as browser:
            response = await browser.get("/")
            await self.links.bus.flush()
            await self.links.bus.publish("test.site.evt", b"heard")
            frame = await asyncio.wait_for(response.content.readuntil(b"heard"), 2)
            self.assertIn(b"data: heard", frame)
            sse.close()

    async def test_a_connection_closed_for_good_is_reported_unless_the_thrall_is_ending(self):
        # Without its streams or the JetStream of the app a thrall would look healthy and do nothing.
        await (await self.connect("storage", "kv")).drain()
        self.assertEqual(self.lost, [])
        await self.links.storage.close()
        self.assertEqual(self.lost, ["storage"])
        await self.links.app.close()
        self.assertEqual(self.lost, ["storage", "kv"])


if __name__ == "__main__":
    unittest.main()
