"""Delivery ledger tests for the Python SDK: a durable cast whose handler keeps crashing the thrall
is given up as poison after max_deliver handler starts, and nothing else is. These need a real
JetStream server; they spawn `nats-server` if present and skip otherwise.

A thrall's crash is simulated by an incarnation of _DurableConsumer on a connection of its own: the
handler starts on the poison cast and never returns, and the incarnation is then cancelled and its
connection closed, so the cast (and the rest of its batch) stays unacknowledged. The server hands
it to the next incarnation once the consumer's ack wait (1 s here) has passed.

Run: uv run --with nats-py -m unittest deliveries_test   (from sdk/python)
"""

import asyncio
import contextlib
import io
import json
import unittest

import nats
from nats.js.api import StorageType, StreamConfig
from nats.js.errors import KeyNotFoundError

import aether
from durable_test import APP, _env, _JetStreamTest, _logger, _mailbox, _ThrallTest, _until

POISON = 0  # the n of the cast whose handler crashes the thrall


class _Incarnation:
    """One life of a durable thrall's consumer: a connection, a mailbox and the consumer's task."""

    def __init__(self, nc, mailbox, task):
        self.nc = nc
        self.mailbox = mailbox
        self.task = task

    async def crash(self):
        """Die with whatever was fetched unacknowledged, as a process killed mid-handler does."""
        self.task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await self.task
        await self.nc.close()

    async def stop(self):
        self.mailbox.close()
        await asyncio.wait_for(self.task, timeout=5)
        await self.nc.close()


class _CrashingHandler:
    """An on_cast for the consumer: the poison cast's handler crashes the thrall on its first
    crashes starts (forever, by default), every other cast is recorded. before(n), when set, is
    awaited as each handler starts."""

    def __init__(self, crashes=None):
        self.crashes = crashes
        self.before = None
        self.starts = []  # the n of each start of the poison cast's handler that crashed
        self.handled = []  # the n of every cast whose handler returned, in order
        self.mailbox = None  # the mailbox of the incarnation running it

    async def __call__(self, e, letter, _ack_sync):
        self.mailbox.started()
        try:
            n = e["payload"]["n"]
            if self.before is not None:
                await self.before(n)
            if n == POISON and (self.crashes is None or len(self.starts) < self.crashes):
                self.starts.append(n)
                await asyncio.Event().wait()  # the thrall dies here
            self.handled.append(n)
        finally:
            self.mailbox.finish(letter)


class _Crashes:
    """Crash loops of a durable thrall, for a test case connected to a JetStream server."""

    async def _incarnation(self, name, on_cast, max_deliver, lines=None):
        """Start an incarnation of the thrall's consumer with AETHER_MAX_DELIVER=max_deliver."""
        nc = await nats.connect(self.url)
        box = _mailbox()
        if isinstance(on_cast, _CrashingHandler):
            on_cast.mailbox = box
        with _env({aether._ENV_MAX_DELIVER: str(max_deliver)}):
            consumer = aether._DurableConsumer(nc, APP, name, box, _logger(lines), on_cast)
        return _Incarnation(nc, box, asyncio.create_task(consumer.run()))

    async def _crash_loop(self, name, handler, max_deliver, crashes, lines=None):
        """Run incarnations that each die on the poison cast's handler, crashes times in all."""
        for i in range(crashes):
            inc = await self._incarnation(name, handler, max_deliver, lines)
            await _until(lambda: len(handler.starts) == i + 1)
            await inc.crash()

    async def _ledger_entry(self, name, seq):
        """The value of the cast's ledger entry, or None when it has none."""
        kv = await self.js.key_value(aether._DELIVERY_BUCKET)
        try:
            return (await kv.get(aether._delivery_key(APP, name, seq))).value
        except KeyNotFoundError:
            return None


class DeliveryLedgerTest(_Crashes, _JetStreamTest):
    async def test_a_cast_that_keeps_crashing_the_thrall_is_given_up_after_max_deliver_starts(self):
        max_deliver, total = 3, 5
        await self._provision("poison")  # the poison cast first, then four innocent ones
        for n in range(total):
            await self.js.publish(aether._sub_cast(APP, "poison"), aether._encode(
                {"v": 1, "id": f"c-{n}", "kind": "cast", "trace": f"t-{n}", "op": "tick", "payload": {"n": n}}))
        await self._create_consumer("poison", ack_wait=1)
        handler, lines = _CrashingHandler(), []

        await self._crash_loop("poison", handler, max_deliver, crashes=max_deliver, lines=lines)
        # The server announces a message a consumer terminated (an ack would remove it from the
        # work queue just the same, without telling).
        terminated = await self.nc.subscribe(
            f"$JS.EVENT.ADVISORY.CONSUMER.MSG_TERMINATED.{aether._stream(APP, 'poison')}.poison")
        last = await self._incarnation("poison", handler, max_deliver, lines)
        try:
            await _until(lambda: len(handler.handled) == total - 1)
            # Nothing comes back once the ack wait has passed: the poison cast is terminated.
            await asyncio.sleep(1.5)
        finally:
            await last.stop()
        advisory = json.loads((await terminated.next_msg(timeout=1)).data)
        await terminated.unsubscribe()

        self.assertEqual(len(handler.starts), max_deliver, "the handler starts max_deliver times, never more")
        self.assertEqual(handler.handled, [1, 2, 3, 4], "the innocent casts of the batch survive the crash loop")
        self.assertEqual((advisory["stream_seq"], advisory["deliveries"]), (1, max_deliver + 1),
                         "the poison cast is terminated, not acked")
        self.assertEqual(last.mailbox.snapshot().get("poison_total"), 1)
        self.assertEqual(last.mailbox.depth, 0, "the poison cast's place in the mailbox is given back")
        self.assertEqual(await self._stored("poison"), 0, "the poison cast does not stay in the stream")
        info = await self._consumer_info("poison")
        self.assertEqual(info.num_ack_pending, 0)

        records = [json.loads(line) for line in lines]
        given_up = [r for r in records if r["msg"].startswith("durable cast given up as poison")]
        self.assertEqual(len(given_up), 1, "the poison cast is logged once")
        self.assertEqual(given_up[0]["msg"], "durable cast given up as poison after 3 handler starts (max_deliver 3)")
        self.assertEqual(given_up[0]["level"], "ERROR")
        self.assertEqual({k: given_up[0][k] for k in ("op", "id", "trace", "stream_seq", "deliveries")},
                         {"op": "tick", "id": "c-0", "trace": "t-0", "stream_seq": 1, "deliveries": max_deliver + 1})
        self.assertNotIn("WARN", [r["level"] for r in records], "the ledger worked throughout")

        for seq in range(1, total + 1):
            self.assertIsNone(await self._ledger_entry("poison", seq), f"the entry of cast {seq} is deleted")
        # The lord of this test provisioned no ledger, so the first incarnation created it, as the lord would.
        bucket = await self.js.stream_info("KV_" + aether._DELIVERY_BUCKET)
        self.assertEqual((bucket.config.max_msgs_per_subject, bucket.config.max_age, bucket.config.storage),
                         (1, 24 * 60 * 60, StorageType.FILE))

    async def test_a_cast_that_succeeds_after_a_redelivery_deletes_its_entry(self):
        await self._provision("flaky", 2)
        await self._create_consumer("flaky", ack_wait=1)
        handler = _CrashingHandler(crashes=1)
        await self._crash_loop("flaky", handler, max_deliver=5, crashes=1)

        seen = []  # the cast's ledger entry while its handler runs

        async def peek(n):
            if n == POISON:
                seen.append(await self._ledger_entry("flaky", 1))

        handler.before = peek
        last = await self._incarnation("flaky", handler, max_deliver=5)
        try:
            await _until(lambda: handler.handled == [0, 1])
            await _until(lambda: last.mailbox.depth == 0)
        finally:
            await last.stop()

        self.assertEqual(seen, [b"1"], "the start is recorded before the handler runs")
        self.assertIsNone(await self._ledger_entry("flaky", 1), "a finished cast's entry is deleted")
        self.assertNotIn("poison_total", last.mailbox.snapshot())
        self.assertEqual(await self._stored("flaky"), 0)

    async def test_an_escalating_handler_deletes_the_entry_before_its_synchronous_ack(self):
        await self._provision("esc", 1)
        await self._create_consumer("esc", ack_wait=1)
        handler = _CrashingHandler()
        await self._crash_loop("esc", handler, max_deliver=5, crashes=1)

        before, after, died = [], [], asyncio.Event()

        async def escalate(_e, letter, ack_sync):
            # What process_cast does on Escalate: ack synchronously, then the process exits.
            before.append(await self._ledger_entry("esc", 1))
            await ack_sync()
            after.append((await self._ledger_entry("esc", 1), await self._stored("esc")))
            died.set()
            await asyncio.Event().wait()

        last = await self._incarnation("esc", escalate, max_deliver=5)
        await asyncio.wait_for(died.wait(), timeout=10)
        await last.crash()

        self.assertEqual(before, [b"1"])
        self.assertEqual(after, [(None, 0)], "the entry is gone by the time the cast is acked")

    async def test_max_deliver_one_gives_up_everything_redelivered(self):
        # Documented: with max_deliver 1 a cast gets its first delivery only, so even an innocent cast
        # that waited behind a crash in the batch is given up. The control for the test below.
        await self._provision("once", 2)
        await self._create_consumer("once", ack_wait=1)
        handler, lines = _CrashingHandler(), []
        await self._crash_loop("once", handler, max_deliver=1, crashes=1)

        last = await self._incarnation("once", handler, max_deliver=1, lines=lines)
        try:
            await _until(lambda: last.mailbox.poisoned == 2)
        finally:
            await last.stop()

        self.assertEqual(handler.handled, [])
        self.assertEqual(await self._stored("once"), 0)
        msgs = [json.loads(line)["msg"] for line in lines]
        self.assertEqual(msgs.count("durable cast given up as poison after 1 handler starts (max_deliver 1)"), 2)

    async def test_without_a_ledger_nothing_is_given_up(self):
        # A stream of someone else's holds the bucket's subjects, so the bucket can be neither opened
        # nor created: the ledger is off. With max_deliver 1, a working ledger would give up both casts.
        await self.js.add_stream(StreamConfig(name="squatter", subjects=[f"$KV.{aether._DELIVERY_BUCKET}.>"]))
        await self._provision("noledger", 2)
        await self._create_consumer("noledger", ack_wait=1)
        handler, lines = _CrashingHandler(crashes=2), []
        await self._crash_loop("noledger", handler, max_deliver=1, crashes=2, lines=lines)

        last = await self._incarnation("noledger", handler, max_deliver=1, lines=lines)
        try:
            await _until(lambda: handler.handled == [0, 1])
            await _until(lambda: last.mailbox.depth == 0)
        finally:
            await last.stop()

        self.assertEqual(len(handler.starts), 2, "the cast is started again after every crash")
        self.assertNotIn("poison_total", last.mailbox.snapshot())
        self.assertEqual(await self._stored("noledger"), 0)
        records = [json.loads(line) for line in lines]
        unavailable = [r for r in records if r["msg"].startswith("delivery ledger unavailable")]
        self.assertEqual(len(unavailable), 3, "one warning as each incarnation starts")
        self.assertEqual({r["level"] for r in unavailable}, {"WARN"})
        self.assertFalse([r for r in records if r["msg"].startswith("durable cast given up")])


class PoisonThrallTest(_Crashes, _ThrallTest):
    """The ledger lives in the durable consumer every behaviour shares: each one gives a poison cast
    up, reports it in its heartbeat and goes on with the rest."""

    async def _gives_up_the_poison_cast(self, starter, defn, name, handled):
        max_deliver = 2
        await self._provision(name, 2)  # the poison cast, then an innocent one
        await self._create_consumer(name, ack_wait=1)
        await self._crash_loop(name, _CrashingHandler(), max_deliver, crashes=max_deliver)

        logged = io.StringIO()
        with contextlib.redirect_stderr(logged), _env({aether._ENV_MAX_DELIVER: str(max_deliver)}):
            await self._start(starter, defn, name)
            beat = await self._heartbeat(name, lambda m: m.get("poison_total") == 1 and m["processed_total"] == 1)

        self.assertEqual(handled, [1], "the poison cast's handler does not start, the innocent one's does")
        self.assertEqual(beat["mailbox_depth"], 0)
        self.assertEqual(await self._stored(name), 0)
        self.assertIn("durable cast given up as poison after 2 handler starts (max_deliver 2)", logged.getvalue())

    async def test_a_genserver_gives_up_a_poison_cast(self):
        handled = []
        await self._gives_up_the_poison_cast(aether.start, self._counter(handled), "gsp", handled)

    async def test_a_state_machine_gives_up_a_poison_cast(self):
        handled = []

        def tick(ev, data, _ctx):
            handled.append(ev.payload["n"])
            return aether.Outcome(data=data)

        fsm = aether.FSM(name="", initial="on", init=lambda _ctx: None,
                         states={"on": aether.State(on={"tick": aether.Reaction(fn=tick)})})
        await self._gives_up_the_poison_cast(aether.start_fsm, fsm, "fsmp", handled)

    async def test_an_event_manager_gives_up_a_poison_cast(self):
        handled = []

        def handle(ev, state, _ctx):
            handled.append(ev.payload["n"])
            return state

        mgr = aether.EventManager(name="", handlers={"h": aether.Handler(handle_event=handle)})
        await self._gives_up_the_poison_cast(aether.start_event, mgr, "evp", handled)

    async def test_a_genserver_that_escalates_on_a_redelivered_cast_leaves_no_entry(self):
        await self._provision("gse", 1)
        await self._create_consumer("gse", ack_wait=1)
        await self._crash_loop("gse", _CrashingHandler(), max_deliver=5, crashes=1)

        entries, exits = [], []

        async def tick(_payload, _state, _ctx):
            entries.append(await self._ledger_entry("gse", 1))
            raise aether.Escalate("still broken")

        defn = aether.def_thrall(name="", init=lambda _ctx: None, handle_cast={"tick": tick})
        saved, aether._exit_process = aether._exit_process, exits.append
        try:
            with contextlib.redirect_stderr(io.StringIO()):
                await self._start(aether.start, defn, "gse")
                await _until(lambda: exits == [1])
        finally:
            aether._exit_process = saved

        self.assertEqual(entries, [b"1"], "the start is recorded before the handler runs")
        self.assertIsNone(await self._ledger_entry("gse", 1), "the entry goes with the synchronous ack")
        self.assertEqual(await self._stored("gse"), 0, "the escalated cast is acked, not redelivered")


class _FailingKV:
    """A bucket whose reads and writes fail until it is mended."""

    def __init__(self):
        self.broken = True
        self.values = {}

    async def get(self, key):
        if self.broken:
            raise ConnectionError("bucket away")
        if key not in self.values:
            raise KeyNotFoundError
        return type("Entry", (), {"value": self.values[key]})()

    async def put(self, key, value):
        if self.broken:
            raise ConnectionError("bucket away")
        self.values[key] = value


class DeliveryLedgerUnitTest(unittest.IsolatedAsyncioTestCase):
    async def test_failures_warn_once_per_stretch_and_never_give_up(self):
        kv, lines = _FailingKV(), []
        ledger = aether._DeliveryLedger(kv, APP, "t", 5, _logger(lines))

        self.assertIsNone(await ledger.starts(1), "a failed read accounts for nothing")
        self.assertFalse(await ledger.record(1, 1), "a failed write counts nothing")
        self.assertIsNone(await ledger.starts(2))
        kv.broken = False
        self.assertEqual(await ledger.starts(1), 0)
        self.assertTrue(await ledger.record(1, 2))
        self.assertEqual(await ledger.starts(1), 2)
        kv.broken = True
        self.assertIsNone(await ledger.starts(1))

        warnings = [json.loads(line)["msg"] for line in lines]
        self.assertEqual(len(warnings), 2, "one warning per stretch of failures")
        self.assertTrue(all(w.startswith("delivery ledger failed") for w in warnings))

    async def test_an_unreadable_entry_counts_as_no_starts(self):
        kv, lines = _FailingKV(), []
        kv.broken = False
        kv.values[aether._delivery_key(APP, "t", 7)] = b"three"
        ledger = aether._DeliveryLedger(kv, APP, "t", 5, _logger(lines))

        self.assertEqual(await ledger.starts(7), 0)
        self.assertEqual([json.loads(line)["msg"] for line in lines],
                         ["unreadable delivery ledger entry, taken as no handler starts"])

    async def test_an_off_ledger_accounts_for_nothing_in_silence(self):
        lines = []
        ledger = aether._DeliveryLedger(None, APP, "t", 5, _logger(lines))
        self.assertIsNone(await ledger.starts(1))
        self.assertEqual(lines, [])

    def test_poison_after_max_deliver_starts(self):
        ledger = aether._DeliveryLedger(None, APP, "t", 3, _logger())
        self.assertEqual([ledger.is_poison(c) for c in range(4)], [False, False, True, True])

    def test_max_deliver_comes_from_the_environment_or_the_default(self):
        cases = {"3": 3, "1": 1, "9223372036854775807": 2 ** 63 - 1, None: aether.DEFAULT_MAX_DELIVER,
                 "": 5, "0": 5, "-2": 5, "+3": 5, " 3": 5, "3.0": 5, "three": 5, "9223372036854775808": 5}
        self.assertEqual(aether.DEFAULT_MAX_DELIVER, 5)
        for raw, want in cases.items():
            with self.subTest(raw=raw), _env({aether._ENV_MAX_DELIVER: raw}):
                consumer = aether._DurableConsumer(None, APP, "t", _mailbox(), _logger(), None)
                self.assertEqual(consumer._ledger.max_deliver, want)


if __name__ == "__main__":
    unittest.main()
