"""Dynamic supervisor client tests for the Python SDK.

They exercise ctx.start_child / ctx.stop_child against a fake lord (a mock nats
connection), so no running NATS is needed. The real lord<->thrall path is covered by
the Go integration tests from AE-013; the contract is identical.

Run: uv run --with nats-py -m unittest dynamic_test   (from sdk/python)
"""

import unittest

import aether


class _Msg:
    def __init__(self, data: bytes):
        self.data = data


class _FakeLord:
    """A mock nats connection: request() decodes the ctl envelope, hands it to reply_fn,
    and returns the reply envelope. `seen` captures the last (subject, request)."""

    def __init__(self, reply_fn):
        self.reply_fn = reply_fn
        self.seen = None

    async def request(self, subject, payload, timeout=None):
        req = aether._decode(payload)
        self.seen = (subject, req)
        return _Msg(aether._encode(self.reply_fn(req)))


def _ok(req, payload=None):
    r = {"v": 1, "id": req.get("id"), "kind": "reply", "status": "ok"}
    if payload is not None:
        r["payload"] = payload
    return r


class DynamicSupervisor(unittest.IsolatedAsyncioTestCase):
    async def test_start_child_sends_spawn_and_returns_name(self):
        lord = _FakeLord(lambda req: _ok(req, {"name": req["payload"]["name"]}))
        ctx = aether.Ctx(nats=lord, name="mgr", app="demo")

        name = await ctx.start_child(
            aether.SpawnSpec(name="worker-1", cmd="./w", restart="transient", durable=True)
        )

        self.assertEqual(name, "worker-1")
        subject, req = lord.seen
        self.assertEqual(subject, "aether._lord.ctl")
        self.assertEqual(req["kind"], "ctl")
        self.assertEqual(req["op"], "spawn")
        self.assertEqual(req["payload"]["cmd"], "./w")
        self.assertEqual(req["payload"]["restart"], "transient")
        self.assertTrue(req["payload"]["durable"])

    async def test_start_child_minimal_omits_optional_fields(self):
        lord = _FakeLord(lambda req: _ok(req, {"name": req["payload"]["name"]}))
        ctx = aether.Ctx(nats=lord, name="mgr", app="demo")

        await ctx.start_child(aether.SpawnSpec(name="w", cmd="./w"))

        _, req = lord.seen
        self.assertEqual(req["payload"], {"name": "w", "cmd": "./w"})

    async def test_start_child_sends_an_argv_as_exec_without_a_cmd(self):
        lord = _FakeLord(lambda req: _ok(req, {"name": req["payload"]["name"]}))
        ctx = aether.Ctx(nats=lord, name="mgr", app="demo")

        await ctx.start_child(aether.SpawnSpec(name="w", exec=["/bin/worker", "two words", "$HOME"]))

        _, req = lord.seen
        self.assertEqual(req["payload"], {"name": "w", "exec": ["/bin/worker", "two words", "$HOME"]})

    async def test_spawn_spec_keeps_its_positional_order(self):
        # Callers may pass the fields by position; exec came later and must not shift them.
        spec = aether.SpawnSpec("w", "./w", "transient", True, True, 100, 1048576, 3)

        self.assertEqual(spec._payload(), {"name": "w", "cmd": "./w", "restart": "transient", "durable": True,
                                           "event_log": True, "mailbox_max": 100, "mailbox_max_bytes": 1048576,
                                           "max_deliver": 3})

    async def test_spawn_spec_refuses_a_string_for_exec(self):
        for value in ("/bin/worker --flag", b"/bin/worker"):
            with self.assertRaisesRegex(TypeError, "list of arguments"):
                aether.SpawnSpec(name="w", exec=value)

    async def test_start_child_carries_the_mailbox_limits(self):
        # The mailbox limits travel under their wire names (internal/wire SpawnSpec).
        lord = _FakeLord(lambda req: _ok(req, {"name": req["payload"]["name"]}))
        ctx = aether.Ctx(nats=lord, name="mgr", app="demo")

        await ctx.start_child(aether.SpawnSpec(name="w", cmd="./w", durable=True, mailbox_max=100,
                                               mailbox_max_bytes=1048576, max_deliver=3))

        _, req = lord.seen
        self.assertEqual(req["payload"], {"name": "w", "cmd": "./w", "durable": True, "mailbox_max": 100,
                                          "mailbox_max_bytes": 1048576, "max_deliver": 3})

    async def test_stop_child_sends_stop_with_name(self):
        lord = _FakeLord(lambda req: _ok(req))
        ctx = aether.Ctx(nats=lord, name="mgr", app="demo")

        await ctx.stop_child("worker-1")

        _, req = lord.seen
        self.assertEqual(req["op"], "stop")
        self.assertEqual(req["payload"]["name"], "worker-1")

    async def test_error_reply_raises(self):
        lord = _FakeLord(lambda req: {
            "v": 1, "id": req.get("id"), "kind": "reply", "status": "error",
            "error": {"type": "spawn_failed", "message": "lord is draining",
                      "retryable": False},
        })
        ctx = aether.Ctx(nats=lord, name="mgr", app="demo")

        with self.assertRaises(RuntimeError):
            await ctx.start_child(aether.SpawnSpec(name="worker-1", cmd="./w"))

    async def test_idempotent_ok_reply_resolves(self):
        # Client-side contract: when the lord answers ok (its idempotent no-op reply), the
        # client returns the name rather than raising - so an owner can call start_child
        # blindly from init. The lord's no-op logic itself is covered by the Go integration test.
        lord = _FakeLord(lambda req: _ok(req, {"name": req["payload"]["name"]}))
        ctx = aether.Ctx(nats=lord, name="mgr", app="demo")

        name = await ctx.start_child(aether.SpawnSpec(name="worker-1", cmd="./w"))
        self.assertEqual(name, "worker-1")

    async def test_timeout_propagates(self):
        class _Timeout:
            async def request(self, *a, **k):
                raise TimeoutError("no lord")

        ctx = aether.Ctx(nats=_Timeout(), name="mgr", app="demo")
        with self.assertRaises(Exception):
            await ctx.start_child(aether.SpawnSpec(name="x", cmd="./x"), timeout=0.1)


if __name__ == "__main__":
    unittest.main()
