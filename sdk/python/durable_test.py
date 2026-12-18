"""Durable cast consumer tests for the Python SDK. These need a real JetStream server; they
spawn `nats-server` if present and skip otherwise (so CI without the binary stays green).

The consumer part drives _DurableConsumer by hand against a mailbox of the test's own; the thrall
part runs durable thralls (GenServer, FSM, event manager) in this test's event loop, the way
mailbox_test does, with the cast stream provisioned as the lord would.

Run: uv run --with nats-py -m unittest durable_test   (from sdk/python)
"""

import asyncio
import contextlib
import io
import json
import os
import random
import shutil
import socket
import subprocess
import tempfile
import time
import unittest
from unittest import mock

import nats
from nats.aio.msg import Msg
from nats.errors import ConnectionReconnectingError, TimeoutError as NatsTimeoutError
from nats.js.api import AckPolicy, ConsumerConfig, DeliverPolicy, RetentionPolicy, StreamConfig

import aether

NATS_SERVER = shutil.which("nats-server")

APP = "dur"
MiB = 1024 * 1024
LARGE = 10 * 1024  # the padding of a large cast: some 10 KiB on the wire


def _logger(lines=None):
    return aether.Logger(base={"component": "test"}, level=10, fmt="json",
                         write=(lines if lines is not None else []).append)


def _mailbox(max=aether.DEFAULT_MAILBOX_MAX, max_bytes=aether.DEFAULT_MAILBOX_MAX_BYTES):
    return aether._Mailbox(aether._MailboxLimits(max, max_bytes), _logger())


def _cast(n, pad=0):
    payload = {"n": n, "pad": "x" * pad} if pad else {"n": n}
    return aether._encode({"v": 1, "kind": "cast", "op": "tick", "payload": payload})


class _WatchedMailbox(aether._Mailbox):
    """A mailbox that counts how often a reader asked it for room and found none."""

    def __init__(self, max_bytes):
        super().__init__(aether._MailboxLimits(aether.DEFAULT_MAILBOX_MAX, max_bytes), _logger())
        self.waits = 0

    def vacancy(self, want, largest):
        room, released = super().vacancy(want, largest)
        if released is not None:
            self.waits += 1
        return room, released


@contextlib.contextmanager
def _failing(method, times, error=ConnectionReconnectingError):
    """Make the first `times` calls of the nats-py message method fail as on a bus that is away."""
    original = getattr(Msg, method)
    left = [times]

    async def flaky(msg, *args, **kwargs):
        if left[0] > 0:
            left[0] -= 1
            raise error()
        return await original(msg, *args, **kwargs)

    with mock.patch.object(Msg, method, flaky):
        yield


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


async def _until(check, timeout=10):
    """Wait until check() holds."""
    deadline = time.monotonic() + timeout
    while not check():
        if time.monotonic() > deadline:
            raise AssertionError("condition not reached in time")
        await asyncio.sleep(0.02)


def _recording(mailbox, handled, before=None):
    """An on_cast that awaits before(n) when given, records the cast's n and ends its letter, as a
    behaviour does."""
    async def on_cast(e, letter, _ack_sync):
        mailbox.started()
        try:
            if before is not None:
                await before(e["payload"]["n"])
            handled.append(e["payload"]["n"])
        finally:
            mailbox.finish(letter)
    return on_cast


@unittest.skipUnless(NATS_SERVER, "nats-server not on PATH")
class _JetStreamTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.port = random.randint(15600, 16600)
        self.dir = tempfile.mkdtemp(prefix="aether-py-dur-")
        self.url = f"nats://127.0.0.1:{self.port}"
        self.proc = subprocess.Popen(
            [NATS_SERVER, "-js", "-a", "127.0.0.1", "-p", str(self.port), "-sd", self.dir],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        for _ in range(100):
            with socket.socket() as s:
                s.settimeout(0.2)
                if s.connect_ex(("127.0.0.1", self.port)) == 0:
                    break
            await asyncio.sleep(0.05)
        self.nc = await nats.connect(self.url)
        self.js = self.nc.jetstream()

    async def asyncTearDown(self):
        await self.nc.close()
        self.proc.terminate()
        self.proc.wait()
        shutil.rmtree(self.dir, ignore_errors=True)

    async def _provision(self, name, casts=0, pad=0):
        """Create the durable mailbox the lord would (a WorkQueue stream over the cast subject) and
        store casts 0..casts-1 in it, each padded with pad bytes."""
        await self.js.add_stream(StreamConfig(name=aether._stream(APP, name),
                                              subjects=[aether._sub_cast(APP, name)],
                                              retention=RetentionPolicy.WORK_QUEUE))
        for n in range(casts):
            await self.js.publish(aether._sub_cast(APP, name), _cast(n, pad))

    async def _create_consumer(self, name, ack_wait):
        """Create the thrall's durable consumer ahead of it, with an ack wait of the test's own; the
        SDK attaches to it as it is."""
        await self.js.add_consumer(aether._stream(APP, name), ConsumerConfig(
            durable_name=name, deliver_policy=DeliverPolicy.ALL, ack_policy=AckPolicy.EXPLICIT,
            ack_wait=ack_wait, max_ack_pending=aether._DURABLE_MAX_ACK_PENDING))

    async def _consumer_info(self, name):
        return await self.js.consumer_info(aether._stream(APP, name), name)

    async def _stored(self, name):
        """How many casts the stream still holds (a WorkQueue stream drops a cast once it is acked)."""
        return (await self.js.stream_info(aether._stream(APP, name))).state.messages


class DurableConsumerTest(_JetStreamTest):
    def _consume(self, name, mailbox, on_cast, lines=None):
        consumer = aether._DurableConsumer(self.nc, APP, name, mailbox, _logger(lines), on_cast)
        return asyncio.create_task(consumer.run())

    async def test_batched_drain_preserves_fifo(self):
        total = 300  # more than a batch holds, so FIFO is exercised across batches
        await self._provision("q", total)
        box, handled = _mailbox(), []
        task = self._consume("q", box, _recording(box, handled))
        try:
            await _until(lambda: len(handled) == total)
        finally:
            box.close()
            await asyncio.wait_for(task, timeout=5)

        self.assertEqual(handled, list(range(total)), "FIFO, nothing lost: casts are handled in arrival order")
        self.assertEqual(box.depth, 0)
        self.assertEqual(await self._stored("q"), 0, "every handled cast is acked")

    async def test_fetches_only_what_the_mailbox_has_room_for(self):
        total, room = 40, 5
        await self._provision("tight", total)
        box, handled, latch = _mailbox(max=room), [], _Latch()

        async def hold_first(n):
            if n == 0:
                await latch.wait()

        task = self._consume("tight", box, _recording(box, handled, hold_first))
        try:
            await asyncio.wait_for(latch.entered.wait(), timeout=5)
            # The first batch fills the mailbox and the consumer waits for room: give a consumer
            # that kept fetching every chance to show it.
            await asyncio.sleep(1.5)
            info = await self._consumer_info("tight")
            self.assertEqual(box.depth, room, "the whole batch counts towards the depth from the fetch on")
            self.assertEqual(info.num_ack_pending, room, "nothing is fetched beyond the room in the mailbox")

            latch.open()
            await _until(lambda: len(handled) == total)
        finally:
            latch.open()
            box.close()
            await asyncio.wait_for(task, timeout=5)

        self.assertEqual(handled, list(range(total)), "after the pause everything is handled, in order")
        self.assertEqual(box.depth, 0)
        self.assertEqual(await self._stored("tight"), 0)

    async def test_a_backlog_of_large_casts_stays_within_the_byte_limit(self):
        # The consumer sizes a batch by the bytes left too, at the size of the largest cast of its
        # previous batch. The first batch, of a size not known yet, may overshoot.
        total = 400
        await self._provision("large", total, LARGE)
        cast_size = max(len(_cast(n, LARGE)) for n in range(total))
        box, handled, held = _mailbox(max_bytes=MiB), [], {}

        async def sample(n):
            held[n] = box.bytes  # a batch is entered whole before its first handler starts

        task = self._consume("large", box, _recording(box, handled, sample))
        try:
            await _until(lambda: len(handled) == total)
        finally:
            box.close()
            await asyncio.wait_for(task, timeout=5)

        self.assertEqual(handled, list(range(total)))
        after_first = max(held[n] for n in range(aether._DURABLE_BATCH, total))
        self.assertLessEqual(after_first, MiB + cast_size, "past the first batch, the bytes stay within the limit")
        self.assertEqual(await self._stored("large"), 0)

    async def test_a_cast_larger_than_the_byte_limit_is_still_handled(self):
        total = aether._DURABLE_BATCH + 20
        await self._provision("huge", total, LARGE)
        box, handled, held = _mailbox(max_bytes=4096), [], {}

        async def sample(n):
            held[n] = box.depth

        task = self._consume("huge", box, _recording(box, handled, sample))
        try:
            await _until(lambda: len(handled) == total)
        finally:
            box.close()
            await asyncio.wait_for(task, timeout=5)

        self.assertEqual(handled, list(range(total)), "an empty mailbox takes one cast however large")
        self.assertEqual({held[n] for n in range(aether._DURABLE_BATCH, total)}, {1}, "one at a time")
        self.assertEqual(await self._stored("huge"), 0)

    async def test_casts_of_a_megabyte_arrive_once_and_in_order(self):
        # A batch of 128 such casts is more than the server's max_pending. While the handlers keep the
        # process from reading, the server would disconnect it, and the casts on the way would come
        # again only after the ack wait, behind later ones.
        total = 150
        await self._provision("megabytes", total, 900_000)
        box, handled = _mailbox(), []

        async def block(_n):
            time.sleep(0.005)

        task = self._consume("megabytes", box, _recording(box, handled, block))
        try:
            await _until(lambda: len(handled) >= total)
            info = await self._consumer_info("megabytes")
        finally:
            box.close()
            await asyncio.wait_for(task, timeout=5)

        self.assertEqual(handled, list(range(total)))
        self.assertEqual(info.delivered.consumer_seq, total, "delivered once each")

    async def test_a_refused_fetch_is_logged_and_repeated_after_a_pause(self):
        # A consumer that serves requests of at most 10 casts refuses the SDK's.
        await self._provision("refused", 1)
        stream = aether._stream(APP, "refused")
        config = {"durable_name": "refused", "ack_policy": "explicit", "ack_wait": 1_000_000_000, "max_batch": 10}
        created = await self.nc.request(f"$JS.API.CONSUMER.DURABLE.CREATE.{stream}.refused",
                                        json.dumps({"stream_name": stream, "config": config}).encode())
        self.assertNotIn("error", json.loads(created.data))
        box, handled, lines = _mailbox(), [], []
        task = self._consume("refused", box, _recording(box, handled), lines)
        await asyncio.sleep(1)
        box.close()
        await asyncio.wait_for(task, timeout=5)

        self.assertEqual(handled, [])
        logged = [json.loads(line) for line in lines]
        self.assertEqual({(line["level"], line["msg"]) for line in logged},
                         {("WARN", "fetching durable casts failed; retrying")})
        self.assertIn("409", logged[0]["err"])
        self.assertLessEqual(len(logged), 4, "a pause of a third of the ack wait between two attempts")

    async def test_a_reader_that_cannot_start_is_logged_and_leaves_nothing_behind(self):
        await self._provision("nostart", 1)
        box, handled, lines = _mailbox(), [], []
        with mock.patch.object(aether._Puller, "open", side_effect=OSError("no answer")):
            await asyncio.wait_for(self._consume("nostart", box, _recording(box, handled), lines), timeout=5)
        self.assertEqual(json.loads(lines[-1])["msg"], "durable consumer setup failed")
        self.assertNotIn("_report_in_progress", repr([t.get_coro() for t in asyncio.all_tasks()]))

    async def test_a_consumer_without_room_by_bytes_waits_for_a_release(self):
        # A message held elsewhere (a call, say) leaves no room for another large cast, though the
        # mailbox is far from its message limit: the consumer waits for a release, without spinning.
        total = aether._DURABLE_BATCH + 50
        await self._provision("wait", total, LARGE)
        box, handled = _WatchedMailbox(max_bytes=MiB), []
        filler = box.enter(MiB - 1000)

        task = self._consume("wait", box, _recording(box, handled))
        try:
            await _until(lambda: len(handled) == aether._DURABLE_BATCH)  # the first batch, sized by count
            await asyncio.sleep(0.5)
            info = await self._consumer_info("wait")
            self.assertEqual(len(handled), aether._DURABLE_BATCH, "nothing is fetched past the bytes left")
            self.assertEqual(info.num_ack_pending, 0)
            self.assertEqual(box.waits, 1, "it waits for a release instead of asking again and again")

            box.release(filler)
            await _until(lambda: len(handled) == total)
        finally:
            box.close()
            await asyncio.wait_for(task, timeout=5)

        self.assertEqual(handled, list(range(total)))
        self.assertEqual(await self._stored("wait"), 0)

    async def test_a_failed_ack_is_logged_and_the_cast_redelivered(self):
        total = 3
        await self._provision("flaky", total)
        await self._create_consumer("flaky", ack_wait=1)
        box, handled, lines = _mailbox(), [], []
        with _failing("ack", times=1):
            task = self._consume("flaky", box, _recording(box, handled), lines)
            try:
                await _until(lambda: len(handled) == total + 1)
            finally:
                box.close()
                await asyncio.wait_for(task, timeout=5)

        self.assertEqual(handled, [0, 1, 2, 0], "the consumer goes on; the server redelivers the cast")
        self.assertEqual(box.depth, 0)
        self.assertEqual(await self._stored("flaky"), 0)
        self.assertIn("acknowledging a durable cast failed, the server redelivers it",
                      [json.loads(line)["msg"] for line in lines])

    async def test_a_batch_slower_than_the_ack_wait_is_not_redelivered(self):
        # The consumer exists with an ack wait of 1 s; each cast takes 2.5 s, so the last of the
        # batch waits 5 s for its turn. The server redelivers an expired cast only to a pull request,
        # and this consumer sends none while it works through a batch, so a second puller on the
        # same consumer, on a connection of its own, stands in for the next process overlapping a
        # restart: whatever the server redelivers, it is handed. Reported in progress, nothing is.
        total = 3
        await self._provision("slow", total)
        await self._create_consumer("slow", ack_wait=1)
        box, handled = _mailbox(), []

        async def work(_n):
            await asyncio.sleep(2.5)

        task = self._consume("slow", box, _recording(box, handled, work))
        rival_nc = await nats.connect(self.url)
        rival = await rival_nc.jetstream().pull_subscribe_bind("slow", stream=aether._stream(APP, "slow"))
        stolen = []
        try:
            await _until(lambda: box.running == 1, timeout=5)
            while len(handled) < total:
                try:
                    stolen += await rival.fetch(total, timeout=0.5)
                except asyncio.TimeoutError:  # nats-py raises its own subclass or the plain one
                    pass
            info = await self._consumer_info("slow")
        finally:
            await rival_nc.close()
            box.close()
            await asyncio.wait_for(task, timeout=5)

        self.assertEqual(handled, list(range(total)), "each cast handled exactly once")
        self.assertEqual([json.loads(m.data)["payload"]["n"] for m in stolen], [], "nothing redelivered elsewhere")
        self.assertEqual(info.num_redelivered, 0)
        self.assertEqual(info.delivered.consumer_seq, total, "every cast delivered once, to one consumer")
        self.assertEqual(info.config.ack_wait, 1, "the consumer is attached as it is, not reconfigured")
        self.assertEqual(await self._stored("slow"), 0)

    async def test_a_drain_finishes_the_cast_in_hand_and_lets_the_rest_go(self):
        total = 10
        await self._provision("drain", total)
        await self._create_consumer("drain", ack_wait=1)
        box, handled, latch = _mailbox(), [], _Latch()

        async def hold_first(n):
            if n == 0:
                await latch.wait()

        task = self._consume("drain", box, _recording(box, handled, hold_first))
        await asyncio.wait_for(latch.entered.wait(), timeout=5)
        self.assertEqual(box.depth, total)

        box.close()
        await asyncio.sleep(0.2)
        self.assertFalse(task.done(), "the cast in hand is finished before the consumer stops")
        latch.open()
        await asyncio.wait_for(task, timeout=5)

        self.assertEqual(handled, [0], "nothing past the cast in hand is handled")
        self.assertEqual(box.depth, 0, "the places of the rest of the batch are given back")
        self.assertEqual(await self._stored("drain"), total - 1, "the cast in hand is acked, the rest is not")

        # Nothing is lost: the next process is handed the rest once the ack wait has passed.
        nxt, rest = _mailbox(), []
        task = self._consume("drain", nxt, _recording(nxt, rest))
        try:
            await _until(lambda: len(rest) == total - 1)
        finally:
            nxt.close()
            await asyncio.wait_for(task, timeout=5)
        self.assertEqual(rest, list(range(1, total)))
        self.assertEqual(await self._stored("drain"), 0)

    async def test_an_idle_consumer_stops_as_soon_as_the_mailbox_closes(self):
        await self._provision("idle")
        box, handled = _mailbox(), []
        task = self._consume("idle", box, _recording(box, handled))
        await asyncio.sleep(0.3)  # inside a fetch that waits for casts that do not come

        started = time.monotonic()
        box.close()
        await asyncio.wait_for(task, timeout=5)
        self.assertLess(time.monotonic() - started, 0.5, "the fetch in progress is abandoned, not waited out")
        self.assertEqual(handled, [])

    async def test_a_message_that_is_not_an_envelope_is_acked_and_skipped(self):
        await self._provision("junk")
        await self.js.publish(aether._sub_cast(APP, "junk"), b"not json")
        await self.js.publish(aether._sub_cast(APP, "junk"), _cast(1))
        box, handled, lines = _mailbox(), [], []
        task = self._consume("junk", box, _recording(box, handled), lines)
        try:
            await _until(lambda: handled == [1])
        finally:
            box.close()
            await asyncio.wait_for(task, timeout=5)

        self.assertEqual(box.depth, 0)
        self.assertEqual(await self._stored("junk"), 0, "the message is acked so it does not come back")
        self.assertIn("dropping a message that is not an envelope", [json.loads(line)["msg"] for line in lines])


class _ThrallTest(_JetStreamTest):
    """Runs durable thralls in this test's event loop, drained when the test ends."""

    async def asyncSetUp(self):
        await super().asyncSetUp()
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
        await super().asyncTearDown()

    async def _start(self, starter, defn, name, mailbox_max=None, mailbox_max_bytes=None):
        """Start a durable thrall in this event loop the way the lord would and return its task
        once its first heartbeat shows it is listening."""
        env = {"AETHER_NATS_URL": self.url, "AETHER_APP": APP, "AETHER_NAME": name,
               "AETHER_LOG_LEVEL": "error", "AETHER_HEARTBEAT_INTERVAL_MS": "100",
               "AETHER_DURABLE": "1", "AETHER_DEADLINE_SKEW_MS": None,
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
            deadline = time.monotonic() + 10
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

    @staticmethod
    def _counter(handled, latch=None):
        """A GenServer whose tick cast records its n, the first one waiting on latch when given."""
        async def tick(payload, state, _ctx):
            if latch is not None and payload["n"] == 0:
                await latch.wait()
            handled.append(payload["n"])
            return state

        return aether.def_thrall(name="", init=lambda _ctx: None, handle_cast={"tick": tick})


class DurableThrallTest(_ThrallTest):
    async def test_a_full_mailbox_pauses_the_genserver_consumer(self):
        total, room = 30, 4
        await self._provision("gs", total)
        handled, latch = [], _Latch()
        await self._start(aether.start, self._counter(handled, latch), "gs", mailbox_max=str(room))
        await asyncio.wait_for(latch.entered.wait(), timeout=5)

        beat = await self._heartbeat("gs", lambda m: m["mailbox_depth"] == room)
        self.assertEqual((beat["mailbox_max"], beat["in_flight"]), (room, 1))
        await asyncio.sleep(1.5)  # a consumer that kept fetching would have fetched more by now
        info = await self._consumer_info("gs")
        self.assertEqual(info.num_ack_pending, room, "nothing is fetched beyond the room in the mailbox")
        beat = await self._heartbeat("gs", lambda m: True)
        self.assertEqual(beat["mailbox_depth"], room)

        latch.open()
        await _until(lambda: len(handled) == total)
        self.assertEqual(handled, list(range(total)), "nothing lost, in order")
        beat = await self._heartbeat("gs", lambda m: m["mailbox_depth"] == 0)
        self.assertEqual(beat["processed_total"], total)
        self.assertEqual(await self._stored("gs"), 0)

    async def test_a_call_is_admitted_while_a_backlog_of_large_casts_drains(self):
        # Sized by count alone, the second batch (128 casts of 10 KiB) would push the mailbox past
        # its 1 MiB and every call would be refused "overloaded" until it was worked off.
        total, at = 300, aether._DURABLE_BATCH  # the first cast of the second batch
        await self._provision("gsl", total, LARGE)
        latch, handled = _Latch(), []

        async def tick(payload, state, _ctx):
            if payload["n"] == at:
                await latch.wait()
            handled.append(payload["n"])
            return state

        defn = aether.def_thrall(name="", init=lambda _ctx: None, handle_cast={"tick": tick},
                                 handle_call={"echo": lambda p, s, _c: (p, s)})
        await self._start(aether.start, defn, "gsl", mailbox_max_bytes=str(MiB))
        await asyncio.wait_for(latch.entered.wait(), timeout=10)

        call = asyncio.ensure_future(aether.Client(self.nc, APP).call("gsl", "echo", "hello", timeout=10))
        try:
            done, _ = await asyncio.wait({call}, timeout=0.5)
            self.assertEqual(done, set(), "the call is admitted and waits its turn, not refused")
        finally:
            latch.open()
        self.assertEqual(await call, "hello")
        await _until(lambda: len(handled) == total)
        self.assertEqual(handled, list(range(total)))

    async def test_an_escalation_whose_ack_fails_still_crashes_the_thrall(self):
        await self._provision("gsx", 1)
        exits = []

        async def tick(_payload, _state, _ctx):
            raise aether.Escalate("broken")

        defn = aether.def_thrall(name="", init=lambda _ctx: None, handle_cast={"tick": tick})
        saved, aether._exit_process = aether._exit_process, exits.append
        try:
            with _failing("ack_sync", times=1), contextlib.redirect_stderr(io.StringIO()):
                await self._start(aether.start, defn, "gsx")
                beat = await self._heartbeat("gsx", lambda m: (m.get("describe") or {}).get("last_error"))
                await _until(lambda: exits == [1])
        finally:
            aether._exit_process = saved

        self.assertEqual(beat["describe"]["last_error"], "escalated: broken", "the dying breath carries the reason")
        self.assertEqual(await self._stored("gsx"), 1, "the ack failed: the cast comes back after the ack wait")

    async def test_a_genserver_drain_leaves_the_rest_of_the_batch_in_the_stream(self):
        total = 8
        await self._provision("gsd", total)
        handled, latch, terminated = [], _Latch(), []
        defn = self._counter(handled, latch)
        defn.terminate = lambda reason, _state: terminated.append((reason, list(handled)))
        task = await self._start(aether.start, defn, "gsd")
        await asyncio.wait_for(latch.entered.wait(), timeout=5)

        await self._drain("gsd")
        await asyncio.sleep(0.2)
        self.assertFalse(task.done(), "the cast in hand is finished first")
        latch.open()
        await asyncio.wait_for(task, timeout=5)

        self.assertEqual(terminated, [("drain", [0])])
        self.assertEqual(await self._stored("gsd"), total - 1, "the cast in hand is acked, the rest waits")

    async def test_a_durable_state_machine_handles_its_casts(self):
        await self._provision("fsm", 5)
        ticks = []

        def tick(ev, data, _ctx):
            ticks.append(ev.payload["n"])
            return aether.Outcome(data=data + 1)

        fsm = aether.FSM(name="", initial="on", init=lambda _ctx: 0,
                         states={"on": aether.State(on={"tick": aether.Reaction(fn=tick)})})
        await self._start(aether.start_fsm, fsm, "fsm", mailbox_max="2")
        await _until(lambda: len(ticks) == 5)
        self.assertEqual(ticks, [0, 1, 2, 3, 4])
        beat = await self._heartbeat("fsm", lambda m: m["mailbox_depth"] == 0 and m["processed_total"] == 5)
        self.assertNotIn("dropped_total", beat, "a durable cast is never dropped")
        self.assertEqual(await self._stored("fsm"), 0)

    async def test_a_durable_event_manager_handles_its_casts(self):
        await self._provision("events", 5)
        seen = []

        def handle(ev, state, _ctx):
            seen.append(ev.payload["n"])
            return state

        mgr = aether.EventManager(name="", handlers={"h": aether.Handler(handle_event=handle)})
        await self._start(aether.start_event, mgr, "events", mailbox_max="2")
        await _until(lambda: len(seen) == 5)
        self.assertEqual(seen, [0, 1, 2, 3, 4])
        beat = await self._heartbeat("events", lambda m: m["mailbox_depth"] == 0 and m["processed_total"] == 5)
        self.assertNotIn("dropped_total", beat, "a durable cast is never dropped")
        self.assertEqual(await self._stored("events"), 0)

    async def test_an_event_manager_drain_finishes_the_event_in_hand(self):
        total = 6
        await self._provision("evd", total)
        seen, latch, terminated = [], _Latch(), []

        async def handle(ev, state, _ctx):
            if ev.payload["n"] == 0:
                await latch.wait()
            seen.append(ev.payload["n"])
            return state

        mgr = aether.EventManager(name="", handlers={"h": aether.Handler(handle_event=handle)},
                                  terminate=lambda reason: terminated.append((reason, list(seen))))
        task = await self._start(aether.start_event, mgr, "evd")
        await asyncio.wait_for(latch.entered.wait(), timeout=5)

        await self._drain("evd")
        await asyncio.sleep(0.2)
        self.assertFalse(task.done(), "the event in hand is finished first")
        latch.open()
        await asyncio.wait_for(task, timeout=5)

        self.assertEqual(terminated, [("drain", [0])])
        self.assertEqual(await self._stored("evd"), total - 1, "the event in hand is acked, the rest waits")


if __name__ == "__main__":
    unittest.main()
