"""Tests of _Puller, the fetch from a pull consumer. They mirror the Go SDK's pull_test.go, need a real
JetStream server and skip when `nats-server` is missing.

Run: uv run --with nats-py -m unittest pull_test   (from sdk/python)
"""

import asyncio
import json
import random
import re
import shutil
import socket
import subprocess
import time
import unittest

import nats
from nats.js.api import ConsumerConfig, RetentionPolicy, StorageType

import aether

NATS_SERVER = shutil.which("nats-server")

# Values that a message stored by anybody may have in its Status header: those the server uses, and one
# it does not.
STATUSES = ["100", "404", "408", "409", "503", "whatever"]


async def _after(delay, make):
    await asyncio.sleep(delay)
    await make()


@unittest.skipUnless(NATS_SERVER, "nats-server not on PATH")
class PullTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        port = random.randint(15501, 16500)
        self.proc = subprocess.Popen(
            [NATS_SERVER, "-js", "-a", "127.0.0.1", "-p", str(port), "-sd", f"/tmp/aether-py-pull-{port}"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        for _ in range(100):
            with socket.socket() as s:
                s.settimeout(0.2)
                if s.connect_ex(("127.0.0.1", port)) == 0:
                    break
            await asyncio.sleep(0.05)
        self.nc = await nats.connect(f"nats://127.0.0.1:{port}")
        self.js = self.nc.jetstream()
        await self.js.add_stream(name="S", subjects=["s"], retention=RetentionPolicy.WORK_QUEUE, storage=StorageType.MEMORY)
        await self.js.add_consumer("S", ConsumerConfig(durable_name="c", ack_wait=30))
        self.puller = await aether._Puller(self.nc, "S", "c").open()

    async def asyncTearDown(self):
        await self.nc.close()
        self.proc.terminate()
        self.proc.wait()

    async def _store(self, *data):
        for d in data:
            await self.js.publish("s", d.encode())

    async def _fetch(self, batch, timeout, puller=None):
        """The data of what a fetch returns, and how long it took."""
        start = time.monotonic()
        msgs = await (puller or self.puller).fetch(batch, timeout)
        return [m.data.decode() for m in msgs], time.monotonic() - start

    async def test_delivers_messages_with_a_status(self):
        # A stored message is delivered whatever its headers say, and can be acknowledged.
        for status in STATUSES:
            await self.js.publish("s", b"", headers={"Status": status})
        await self._store("last")
        msgs = await self.puller.fetch(100, 5)
        self.assertEqual([(m.headers or {}).get("Status") for m in msgs], [*STATUSES, None])
        for m in msgs:
            await m.ack_sync()
        info = await self.js.consumer_info("S", "c")
        self.assertEqual((info.num_ack_pending, info.num_pending), (0, 0))

    async def test_does_not_wait_for_a_full_batch(self):
        await self._store("0", "1", "2", "3", "4")
        for want in (["0", "1", "2"], ["3", "4"]):
            got, took = await self._fetch(3, 10)
            self.assertEqual(got, want)
            self.assertLess(took, 2)

    async def test_waits_for_the_first_message(self):
        got, took = await self._fetch(10, 0.3)
        self.assertEqual(got, [])
        self.assertGreater(took, 0.26)
        self.assertEqual(self.puller._requests, 1)

        later = asyncio.create_task(_after(0.2, lambda: self._store("late")))
        got, took = await self._fetch(10, 10)
        await later
        self.assertEqual(got, ["late"])
        self.assertLess(took, 2)

    async def test_keeps_what_came_late(self):
        # The server still holds the request of a fetch that was cancelled, and answers it.
        fetching = asyncio.create_task(self.puller.fetch(10, 60))
        await asyncio.sleep(0.1)
        fetching.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await fetching
        await self._store("late")
        async with asyncio.timeout(5):
            while not self.puller._inbox.arrived:
                await asyncio.sleep(0.001)
        got, took = await self._fetch(10, 10)
        self.assertEqual(got, ["late"])
        self.assertLess(took, 2)
        self.assertEqual(self.puller._requests, 1)

    async def test_limits_a_batch_in_bytes(self):
        size, total = 900_000, 20
        await self._store(*(str(n).ljust(size) for n in range(total)))
        taken = []
        while len(taken) < total:
            got, took = await self._fetch(100, 10)
            self.assertLess(took, 5)
            self.assertLessEqual(len(got) * size, aether._PULL_MAX_BYTES)
            taken += [int(d) for d in got]
        self.assertEqual(taken, list(range(total)))

    async def test_delivers_the_largest_message(self):
        # Also when the server takes larger messages than a batch otherwise has bytes.
        self.assertGreaterEqual(self.puller._max_bytes(), self.nc.max_payload + aether._PULL_OVERHEAD)
        await self._store("x" * self.nc.max_payload)
        got, _ = await self._fetch(10, 5)
        self.assertEqual(len(got), 1)
        self.nc._max_payload = 20 * 1024 * 1024
        self.assertGreater(self.puller._max_bytes(), 20 * 1024 * 1024)

    async def test_inbox_cannot_be_guessed(self):
        other = aether._Puller(self.nc, "S", "c")
        secrets = [re.search(r"\.([0-9a-f]{32})\.$", p._inbox.prefix) for p in (self.puller, other)]
        self.assertTrue(all(secrets))
        self.assertNotEqual(secrets[0][1], secrets[1][1])

    async def test_has_no_limit_but_the_requests(self):
        # A limit of the subscription's own would make it drop messages that were asked for.
        sub = self.puller._inbox._sub
        self.assertEqual((sub._pending_msgs_limit, sub._pending_bytes_limit), (-1, -1))

    async def test_reports_a_deleted_consumer(self):
        deleting = asyncio.create_task(_after(0.1, lambda: self.js.delete_consumer("S", "c")))
        start = time.monotonic()
        with self.assertRaisesRegex(RuntimeError, "409"):
            await self.puller.fetch(10, 10)
        await deleting
        self.assertLess(time.monotonic() - start, 5)

    async def test_close_ends_the_subscription(self):
        await self.puller.close()
        await self._store("x")
        got, _ = await self._fetch(10, 0.3)
        self.assertEqual(got, [])

    # The server's rarer answers come only under circumstances that are hard to bring about, so a
    # scripted consumer gives them.

    async def _scripted(self, answer):
        """A puller whose requests go to answer(n, request, body): n counts from 1."""
        puller = await aether._Puller(self.nc, "none", "none").open()
        puller._next = "scripted.next"
        self.asked = []

        async def on_request(request):
            self.asked.append(json.loads(request.data))
            await answer(len(self.asked), request, self.asked[-1])

        self.scripted = await self.nc.subscribe("scripted.next", cb=on_request)
        return puller

    async def _say(self, subject, status):
        await self.nc.publish(subject, b"", headers={"Status": status})

    async def _deliver(self, request, data):
        await self.nc.publish(request.reply, data, reply="ack.x")

    async def test_asks_again_and_waits(self):
        # Turned away while other requests wait for what there is, the fetch asks again and waits too.
        for status in (aether._STATUS_NO_MESSAGES, aether._STATUS_TIMEOUT):
            async def answer(n, request, _body, status=status):
                if n == 1:
                    await self._say(request.reply, status)
                else:
                    await self._deliver(request, b"x")

            puller = await self._scripted(answer)
            got, _ = await self._fetch(10, 5, puller)
            self.assertEqual(got, ["x"])
            self.assertEqual([(r["batch"], r["no_wait"]) for r in self.asked], [(10, True), (1, False)])
            await self.scripted.unsubscribe()

    async def test_does_not_ask_forever(self):
        async def answer(_n, request, _body):
            await self._say(request.reply, aether._STATUS_TIMEOUT)

        got, took = await self._fetch(10, 0.3, await self._scripted(answer))
        self.assertEqual(got, [])
        self.assertGreater(took, 0.26)
        self.assertEqual(len(self.asked), 2)

    async def test_ignores_the_end_of_an_earlier_request(self):
        async def answer(_n, request, _body):
            earlier = request.reply.rpartition(".")[0] + ".earlier"
            await self._say(earlier, "409")
            await self._deliver(request, b"a")
            await self._say(earlier, aether._STATUS_TIMEOUT)
            await self._deliver(request, b"b")
            await self._say(request.reply, aether._STATUS_TIMEOUT)

        got, _ = await self._fetch(10, 5, await self._scripted(answer))
        self.assertEqual(got, ["a", "b"])

    async def test_reports_a_refusal(self):
        for status in ("400", "409", "503"):
            async def answer(_n, request, _body, status=status):
                await self._say(request.reply, status)

            puller = await self._scripted(answer)
            with self.assertRaisesRegex(RuntimeError, status):
                await puller.fetch(10, 5)
            await self.scripted.unsubscribe()


if __name__ == "__main__":
    unittest.main()
