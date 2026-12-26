"""Thrall-side singleton fencing tests for the Python SDK. These need a real JetStream server;
they spawn `nats-server` if present and skip otherwise (so CI without the binary stays green).

Run: uv run --with nats-py -m unittest fencing_test   (from sdk/python)
"""

import asyncio
import json
import os
import random
import shutil
import socket
import subprocess
import time
import unittest
from types import SimpleNamespace
from unittest import mock

import nats
from nats.js.errors import KeyNotFoundError

import aether

NATS_SERVER = shutil.which("nats-server")
BUCKET = "aether_singletons"

# fast lease/interval so the tests do not wait the real 3s TTL.
LEASE_MS = 500
INTERVAL_MS = 100


class EnvConfigTest(unittest.TestCase):
    def test_reads_injected_token(self):
        os.environ["AETHER_SINGLETON_BUCKET"] = BUCKET
        os.environ["AETHER_SINGLETON_KEY"] = "svc"
        os.environ["AETHER_SINGLETON_EPOCH"] = "7"
        self.assertEqual(
            aether._fence_config_from_env(),
            {"bucket": BUCKET, "key": "svc", "epoch": 7},
        )
        del os.environ["AETHER_SINGLETON_EPOCH"]
        self.assertIsNone(aether._fence_config_from_env())
        del os.environ["AETHER_SINGLETON_BUCKET"]
        del os.environ["AETHER_SINGLETON_KEY"]

    def test_ctx_singleton_epoch_expression(self):
        # This is exactly what the Ctx constructions set for ctx.singleton_epoch.
        self.assertEqual((aether._fence_config_from_env() or {}).get("epoch", 0), 0)
        os.environ["AETHER_SINGLETON_BUCKET"] = BUCKET
        os.environ["AETHER_SINGLETON_KEY"] = "svc"
        os.environ["AETHER_SINGLETON_EPOCH"] = "7"
        self.assertEqual((aether._fence_config_from_env() or {}).get("epoch", 0), 7)
        del os.environ["AETHER_SINGLETON_BUCKET"]
        del os.environ["AETHER_SINGLETON_KEY"]
        del os.environ["AETHER_SINGLETON_EPOCH"]

    def test_reads_lord_liveness_token(self):
        self.assertIsNone(aether._lord_fence_config_from_env())  # no env -> no fencing
        os.environ["AETHER_LORD_BUCKET"] = "aether_lords"
        os.environ["AETHER_LORD_KEY"] = "demo"
        os.environ["AETHER_LORD_EPOCH"] = "12"
        self.assertEqual(
            aether._lord_fence_config_from_env(),
            {"bucket": "aether_lords", "key": "demo", "epoch": 12},
        )
        del os.environ["AETHER_LORD_BUCKET"]
        del os.environ["AETHER_LORD_KEY"]
        del os.environ["AETHER_LORD_EPOCH"]


class ScriptedKV:
    """A bucket whose reads are given in advance; the last one repeats."""

    def __init__(self, *reads):
        self.reads, self.count = reads, 0

    async def get(self, _key):
        read = self.reads[min(self.count, len(self.reads) - 1)]
        self.count += 1
        return await read()


def holding(epoch):
    async def read():
        return SimpleNamespace(value=json.dumps({"epoch": epoch}).encode())
    return read


def failed_after(seconds):
    async def read():
        await asyncio.sleep(seconds)
        raise ConnectionError("unreachable")
    return read


async def missing():
    raise KeyNotFoundError


async def hung():
    await asyncio.sleep(3600)


held, superseded, failed = holding(1), holding(2), failed_after(0)


class FencingPolicyTest(unittest.IsolatedAsyncioTestCase):
    """The policy itself needs no server."""

    STRICT = {"lease_ms": 100, "interval_ms": 20}
    PATIENT = {**STRICT, "recheck": True, "read_timeout_ms": 60}

    async def _run(self, policy, *reads):
        """Watch the reads for a second; return why the token was given up ("" when it was not) and
        after how many reads."""
        kv, lost = ScriptedKV(*reads), []
        try:
            await asyncio.wait_for(
                aether._fencing("test", kv, {"key": "k", "epoch": 1}, mock.Mock(), asyncio.Event(),
                                lost.append, **policy), 1.0)
        except asyncio.TimeoutError:
            pass  # still watching
        return (lost[0] if lost else ""), kv.count

    async def test_a_key_that_comes_back_is_no_loss(self):
        self.assertEqual((await self._run(self.PATIENT, held, missing, held))[0], "")

    async def test_a_key_that_stays_away_is_a_loss_on_the_second_read(self):
        self.assertEqual(await self._run(self.PATIENT, held, missing), ("test lost (key gone)", 3))

    async def test_a_failed_read_is_no_first_miss(self):
        self.assertEqual((await self._run(self.PATIENT, held, failed, missing, held))[0], "")

    async def test_a_superseded_epoch_is_final_at_once(self):
        for first in (held, missing):
            self.assertEqual(await self._run(self.PATIENT, first, superseded),
                             ("test lost (epoch superseded)", 2))

    async def test_one_failure_past_the_lease_is_no_loss(self):
        policy = {**self.PATIENT, "read_timeout_ms": None}
        self.assertEqual((await self._run(policy, held, failed_after(0.2), held))[0], "")

    async def test_failures_past_the_lease_are_a_loss(self):
        self.assertEqual((await self._run(self.PATIENT, failed))[0],
                         "test unverifiable for over 100ms: unreachable")

    async def test_reads_without_an_answer_are_cut_short(self):
        self.assertEqual((await self._run(self.PATIENT, hung))[0],
                         "test unverifiable for over 100ms: TimeoutError")

    async def test_without_the_recheck_the_first_miss_and_the_first_late_failure_are_a_loss(self):
        self.assertEqual(await self._run(self.STRICT, held, missing, held), ("test lost (key gone)", 2))
        self.assertEqual((await self._run(self.STRICT, held, failed_after(0.2), held))[0],
                         "test unverifiable for over 100ms: unreachable")

    async def test_a_thrall_watches_its_lord_with_the_recheck(self):
        env = {"AETHER_LORD_BUCKET": "aether_lords", "AETHER_LORD_KEY": "demo", "AETHER_LORD_EPOCH": "1"}
        kv, lost, stop = ScriptedKV(missing, held), [], asyncio.Event()
        js = SimpleNamespace(key_value=mock.AsyncMock(return_value=kv))
        with mock.patch.dict(os.environ, env), mock.patch.object(aether, "_jetstream", return_value=js), \
                mock.patch.object(aether, "_exit_on_lost", return_value=lost.append):
            task = await aether._start_lord_liveness_fencing(None, "t", mock.Mock(), stop)
            while kv.count < 2 and not task.done():
                await asyncio.sleep(0.05)
        stop.set()
        await task
        self.assertEqual(lost, [])


@unittest.skipUnless(NATS_SERVER, "nats-server not on PATH")
class FencingTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.port = random.randint(15500, 16500)
        self.dir = f"/tmp/aether-py-fence-{self.port}"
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
        self.url = f"nats://127.0.0.1:{self.port}"
        self.nc = await nats.connect(self.url)
        self._tasks: list[asyncio.Task] = []

    async def asyncTearDown(self):
        for t in self._tasks:
            t.cancel()
        if not self.nc.is_closed:
            await self.nc.close()
        self.proc.terminate()

    async def _put_record(self, conn, key, epoch):
        js = conn.jetstream()
        kv = await js.create_key_value(bucket=BUCKET)
        await kv.put(key, json.dumps({"holder": "lord-a", "ts": 0, "epoch": epoch}).encode())

    async def _run_fencing(self, conn, key, epoch, on_lost, lease_ms=LEASE_MS, interval_ms=INTERVAL_MS, **policy):
        cfg = {"bucket": BUCKET, "key": key, "epoch": epoch}
        kv = await conn.jetstream().key_value(BUCKET)
        task = asyncio.create_task(
            aether._fencing("singleton fencing", kv, cfg, aether.new_logger(), asyncio.Event(),
                            on_lost, lease_ms, interval_ms, **policy)
        )
        self._tasks.append(task)  # keep a reference so the task is not GC'd mid-run
        return task

    async def test_stays_while_epoch_holds(self):
        await self._put_record(self.nc, "hold", 1)
        fired = []
        task = await self._run_fencing(self.nc, "hold", 1, lambda r: fired.append(r))
        await asyncio.sleep((LEASE_MS + 3 * INTERVAL_MS) / 1000.0)
        task.cancel()
        self.assertEqual(fired, [])

    async def test_fires_on_epoch_takeover(self):
        await self._put_record(self.nc, "takeover", 1)
        lost = asyncio.get_event_loop().create_future()
        await self._run_fencing(self.nc, "takeover", 1, lambda r: lost.set_result(r))
        await self._put_record(self.nc, "takeover", 2)  # a successor stamps a new epoch
        await asyncio.wait_for(lost, timeout=2.0)

    async def test_fires_when_key_gone(self):
        await self._put_record(self.nc, "purge", 1)
        lost = asyncio.get_event_loop().create_future()
        await self._run_fencing(self.nc, "purge", 1, lambda r: lost.set_result(r))
        js = self.nc.jetstream()
        kv = await js.key_value(BUCKET)
        await kv.purge("purge")
        await asyncio.wait_for(lost, timeout=2.0)

    async def test_survives_an_expired_lease_the_lord_renews(self):
        await self._put_record(self.nc, "expired", 1)
        kv = await self.nc.jetstream().key_value(BUCKET)
        await kv.purge("expired")  # gone when the first read comes, back before the second one
        fired = []
        await self._run_fencing(self.nc, "expired", 1, fired.append, lease_ms=1200, interval_ms=400, recheck=True)
        await asyncio.sleep(0.2)
        await self._put_record(self.nc, "expired", 1)
        await asyncio.sleep(1.2)
        self.assertEqual(fired, [])

    async def test_fires_only_after_lease_when_unreachable(self):
        # A dedicated connection we can close without disturbing setUp/tearDown.
        own = await nats.connect(self.url)
        await self._put_record(own, "unreachable", 1)
        start = time.monotonic()
        fired_at = []
        await self._run_fencing(own, "unreachable", 1, lambda r: fired_at.append(time.monotonic() - start))

        # Let the loop confirm the lock once, then make the KV unverifiable.
        await asyncio.sleep(INTERVAL_MS / 1000.0)
        await own.close()

        # Must not fire before the lease elapses.
        await asyncio.sleep((LEASE_MS - 2 * INTERVAL_MS) / 1000.0)
        self.assertEqual(fired_at, [])

        # Must fire once the lease has elapsed.
        await asyncio.sleep((LEASE_MS + 3 * INTERVAL_MS) / 1000.0)
        self.assertTrue(fired_at, "fencing did not fire after the lease elapsed")
        self.assertGreaterEqual(fired_at[0], LEASE_MS / 1000.0)


if __name__ == "__main__":
    unittest.main()
