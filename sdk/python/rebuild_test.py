"""Event-sourced rebuild tests for the Python SDK. These need a real JetStream server; they
spawn `nats-server` if present and skip otherwise (so CI without the binary stays green).

Run: uv run --with nats-py -m unittest rebuild_test   (from sdk/python)
"""

import asyncio
import random
import shutil
import socket
import subprocess
import unittest

import nats
from nats.js.api import RetentionPolicy, StorageType

import aether

NATS_SERVER = shutil.which("nats-server")

# Stands in for the production fetch timeout in tests whose replay has to sit out a fetch that
# gets no events, so they stay fast.
FETCH_TIMEOUT = 0.3


@unittest.skipUnless(NATS_SERVER, "nats-server not on PATH")
class RebuildTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.port = random.randint(14500, 15500)
        self.dir = f"/tmp/aether-py-js-{self.port}"
        self.proc = subprocess.Popen(
            [NATS_SERVER, "-js", "-a", "127.0.0.1", "-p", str(self.port), "-sd", self.dir],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        # Wait for the port to accept connections before connecting (avoids noisy retries).
        for _ in range(100):
            with socket.socket() as s:
                s.settimeout(0.2)
                if s.connect_ex(("127.0.0.1", self.port)) == 0:
                    break
            await asyncio.sleep(0.05)
        self.nc = await nats.connect(f"nats://127.0.0.1:{self.port}")

    async def asyncTearDown(self):
        await self.nc.close()
        self.proc.terminate()
        self.proc.wait()

    async def _provision(self, name, **config):
        js = self.nc.jetstream()
        await js.add_stream(
            name=aether._stream_evt("es", name),
            subjects=[aether._sub_evt("es", name)],
            retention=RetentionPolicy.LIMITS,
            storage=StorageType.MEMORY,
            **config,
        )

    def _ctx(self, name):
        return aether.Ctx(nats=self.nc, name=name, app="es")

    async def test_empty_log_returns_initial(self):
        await self._provision("empty")
        got = await aether.rebuild(self._ctx("empty"), 7, lambda ev, s: 0)
        self.assertEqual(got, 7)

    async def test_purged_log_returns_initial(self):
        # A log that once held events but was purged: last_seq > 0, no messages -> initial.
        await self._provision("purged")
        ctx = self._ctx("purged")
        for n in (1, 2, 3):
            await ctx.append({"n": n})
        await self.nc.jetstream().purge_stream(aether._stream_evt("es", "purged"))
        got = await aether.rebuild(self._ctx("purged"), 7, lambda ev, s: 0)
        self.assertEqual(got, 7)

    async def test_append_then_rebuild(self):
        await self._provision("acct")
        ctx = self._ctx("acct")
        for delta in (10, 5, 3):
            await ctx.append({"delta": delta})
        got = await aether.rebuild(self._ctx("acct"), 0, lambda ev, bal: bal + ev["delta"])
        self.assertEqual(got, 18)

    async def test_rebuild_preserves_order(self):
        await self._provision("seq")
        ctx = self._ctx("seq")
        for i in range(5):
            await ctx.append({"n": i})
        got = await aether.rebuild(self._ctx("seq"), [], lambda ev, acc: acc + [ev["n"]])
        self.assertEqual(got, [0, 1, 2, 3, 4])

    async def test_append_dedup_key(self):
        # Same dedup_key twice -> one record; a different key -> a second record.
        js = self.nc.jetstream()
        await js.add_stream(
            name=aether._stream_evt("es", "dedup"),
            subjects=[aether._sub_evt("es", "dedup")],
            retention=RetentionPolicy.LIMITS,
            storage=StorageType.MEMORY,
            duplicate_window=60,  # seconds, as the lord provisions explicitly
        )
        ctx = self._ctx("dedup")
        await ctx.append({"delta": 10}, dedup_key="cmd-1")
        await ctx.append({"delta": 10}, dedup_key="cmd-1")
        await ctx.append({"delta": 20}, dedup_key="cmd-2")
        si = await js.stream_info(aether._stream_evt("es", "dedup"))
        self.assertEqual(si.state.messages, 2)

    async def test_append_reject_duplicate(self):
        # With reject_duplicate the second append of the same key raises and nothing is stored;
        # a fresh key still appends normally.
        await self._provision("strict", duplicate_window=60)
        ctx = self._ctx("strict")
        await ctx.append({"delta": 10}, dedup_key="cmd-1", reject_duplicate=True)
        with self.assertRaises(aether.DuplicateAppend) as caught:
            await ctx.append({"delta": 10}, dedup_key="cmd-1", reject_duplicate=True)
        self.assertEqual(caught.exception.dedup_key, "cmd-1")
        await ctx.append({"delta": 20}, dedup_key="cmd-2", reject_duplicate=True)
        si = await self.nc.jetstream().stream_info(aether._stream_evt("es", "strict"))
        self.assertEqual(si.state.messages, 2)

    async def test_append_reject_duplicate_without_key(self):
        # Without a dedup_key no duplicate can occur: identical events are both stored.
        await self._provision("nokey", duplicate_window=60)
        ctx = self._ctx("nokey")
        await ctx.append({"delta": 10}, reject_duplicate=True)
        await ctx.append({"delta": 10}, reject_duplicate=True)
        si = await self.nc.jetstream().stream_info(aether._stream_evt("es", "nokey"))
        self.assertEqual(si.state.messages, 2)

    async def _rebuild_after_delete(self, name, delete_seq):
        """Append events n=1..5, delete the one at delete_seq, rebuild; returns (folded, secs)."""
        await self._provision(name)
        ctx = self._ctx(name)
        for n in (1, 2, 3, 4, 5):
            await ctx.append({"n": n})
        await self.nc.jetstream().delete_msg(aether._stream_evt("es", name), delete_seq)
        loop = asyncio.get_running_loop()
        start = loop.time()
        got = await aether.rebuild(self._ctx(name), [], lambda ev, acc: acc + [ev["n"]])
        return got, loop.time() - start

    async def test_rebuild_deleted_last_message(self):
        # The log's last sequence is never delivered: the replay must end on num_pending == 0
        # instead of waiting for the fetch to time out.
        got, elapsed = await self._rebuild_after_delete("deltail", 5)
        self.assertEqual(got, [1, 2, 3, 4])
        self.assertLess(elapsed, 2.0)

    async def test_rebuild_deleted_middle_message(self):
        got, elapsed = await self._rebuild_after_delete("delmid", 3)
        self.assertEqual(got, [1, 2, 4, 5])
        self.assertLess(elapsed, 2.0)

    async def test_rebuild_incomplete_raises(self):
        # More events than one fetch batch (256). The fold deletes the replay consumer on the
        # first event, so the second fetch fails: rebuild must raise, not return the partial fold.
        await self._provision("broken")
        ctx = self._ctx("broken")
        for n in range(300):
            await ctx.append({"n": n})
        js = self.nc.jetstream()
        stream = aether._stream_evt("es", "broken")
        consumers_deleted = False

        async def fold(ev, count):
            nonlocal consumers_deleted
            if not consumers_deleted:
                for ci in await js.consumers_info(stream):
                    await js.delete_consumer(stream, ci.name)
                consumers_deleted = True
            return count + 1

        with self.assertRaises(aether.ReplayIncomplete) as caught:
            await aether._replay_event_log(self._ctx("broken"), 0, fold, FETCH_TIMEOUT)
        self.assertTrue(consumers_deleted)
        self.assertEqual(caught.exception.replayed, 256)
        self.assertEqual(caught.exception.last, 300)
        self.assertIsNotNone(caught.exception.__cause__)

    async def test_rebuild_log_purged_during_replay(self):
        # The fold purges the log on the first event of a log larger than one fetch batch. The
        # events already fetched still count the purged ones as pending, so the replay waits for
        # more; when the fetch times out the replay consumer has nothing left to deliver, so the
        # replay is complete with the batch fetched before the purge.
        await self._provision("purgedmid")
        ctx = self._ctx("purgedmid")
        for n in range(1, 601):
            await ctx.append({"n": n})
        js = self.nc.jetstream()
        stream = aether._stream_evt("es", "purgedmid")
        purged = False

        async def fold(ev, acc):
            nonlocal purged
            if not purged:
                purged = True
                await js.purge_stream(stream)
            return acc + [ev["n"]]

        loop = asyncio.get_running_loop()
        start = loop.time()
        got = await aether._replay_event_log(self._ctx("purgedmid"), [], fold, FETCH_TIMEOUT)
        self.assertEqual(got, list(range(1, 257)))
        self.assertLess(loop.time() - start, 3.0)  # a single fetch wait, not more

    async def test_replay_consumer_outlives_slow_fold(self):
        # Without an inactive threshold the server deletes the ephemeral replay consumer after
        # 5 s without a fetch, which a slow fold of a whole batch can exceed, and the replay then
        # fails. Proving that end to end would sit out the server's 5 s, so the fold checks the
        # replay consumer's configuration instead.
        await self._provision("slowfold")
        ctx = self._ctx("slowfold")
        await ctx.append({"n": 1})
        js = self.nc.jetstream()
        stream = aether._stream_evt("es", "slowfold")
        thresholds = []

        async def fold(ev, count):
            thresholds.extend(ci.config.inactive_threshold for ci in await js.consumers_info(stream))
            return count + 1

        self.assertEqual(await aether.rebuild(self._ctx("slowfold"), 0, fold), 1)
        self.assertEqual(thresholds, [aether._REPLAY_INACTIVE_THRESHOLD])

    async def test_rebuild_bounded_log(self):
        # A stream that keeps only the last 2 events: rebuild folds the retained tail, fast.
        js = self.nc.jetstream()
        await js.add_stream(
            name=aether._stream_evt("es", "bounded"),
            subjects=[aether._sub_evt("es", "bounded")],
            retention=RetentionPolicy.LIMITS,
            storage=StorageType.MEMORY,
            max_msgs=2,
        )
        ctx = self._ctx("bounded")
        for n in (1, 2, 3, 4, 5):
            await ctx.append({"n": n})
        loop = asyncio.get_running_loop()
        start = loop.time()
        got = await aether.rebuild(self._ctx("bounded"), [], lambda ev, acc: acc + [ev["n"]])
        self.assertEqual(got, [4, 5])
        self.assertLess(loop.time() - start, 3.0)  # must not hang on the fetch wait


if __name__ == "__main__":
    unittest.main()
