"""The identity probe, Python flavour. See README.md in this directory."""

import os
import subprocess
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "sdk", "python"))

import aether  # noqa: E402

TIMEOUT = 2.0
refusals = []  # what the server has refused so far, as the connection reports it


def init(ctx):
    reported = ctx.nats._error_cb

    async def on_error(err):
        refusals.append(str(err))
        await reported(err)

    ctx.nats._error_cb = on_error
    return []


async def server_verdict(ctx, send):
    """Send something, wait for the server to have dealt with it and return its refusal."""
    before = len(refusals)
    await send
    # nats-py writes the ping of a flush ahead of what it has buffered, so one flush is no barrier.
    await ctx.nats.flush()
    await ctx.nats.flush()
    return refusals[-1] if len(refusals) > before else "accepted"


async def allowed(send):
    """Await send and turn the SDK's refusal into one the test can read."""
    try:
        return await send
    except aether.NotAllowedError as err:
        raise aether.Refuse("not_allowed", str(err))


def whoami(_p, s, ctx):
    return str(ctx.caller), s


def order(_p, s, ctx):
    return f"done for {ctx.caller}", [*s, f"order from {ctx.caller}"]


def notes(_p, s, _ctx):
    return s, s


async def call(p, s, ctx):
    return await allowed(ctx.call(p["target"], p["op"], timeout=TIMEOUT, idempotency_key=p.get("idem"))), s


async def cast(p, s, ctx):
    return await ctx.cast(p["target"], p["op"]), s


async def cast_confirmed(p, s, ctx):
    return await ctx.cast_confirmed(p["target"], p["op"], timeout=TIMEOUT, idempotency_key=p.get("idem")), s


async def raw(p, s, ctx):
    return await server_verdict(
        ctx, ctx.nats.publish(p["subject"], p.get("data", "").encode(), reply=p.get("reply", ""))), s


async def listen(p, s, ctx):
    return await server_verdict(ctx, ctx.nats.subscribe(p)), s


async def append(p, s, ctx):
    return await ctx.append(p), s


async def kvput(p, s, ctx):
    kv = await ctx.nats.jetstream().create_key_value(bucket="own", direct=True)
    await kv.put("k", aether._encode(p))
    return None, s


async def spawn(p, s, ctx):
    try:
        return await ctx.start_child(aether.SpawnSpec(**p), timeout=TIMEOUT), s
    except Exception as err:  # noqa: BLE001
        raise aether.Refuse("spawn", str(err))


async def stop(p, s, ctx):
    return await ctx.stop_child(p, timeout=2 * TIMEOUT), s


async def replay(_p, s, ctx):
    return await allowed(aether.rebuild(ctx, 0, lambda _event, n: n + 1)), s


def key_in_child(_p, s, _ctx):
    return "AETHER_NATS_NKEY=" in subprocess.run(["env"], capture_output=True, text=True).stdout, s


def epoch(_p, s, ctx):
    return ctx.singleton_epoch, s


def note(_p, s, ctx):
    return [*s, f"note from {ctx.caller}"]


def report(p, s, _ctx):
    return [*s, p]


def die(_p, _s, _ctx):
    os._exit(1)


async def tell_log(_ev, s, ctx):
    await ctx.cast("log", "report", f"{ctx.name} heard {ctx.caller}")
    return s


# The name of each is taken from AETHER_NAME.
kind = os.environ.get("PROBE_KIND")
if kind == "fsm":
    aether.run_fsm(aether.def_fsm("", "on", lambda _ctx: [], {"on": aether.State(on={
        "whoami": aether.Reaction(fn=lambda _ev, data, ctx: aether.Outcome(data=data, reply=str(ctx.caller))),
        "note": aether.Reaction(fn=lambda _ev, data, ctx: aether.Outcome(data=[*data, f"note from {ctx.caller}"])),
        "notes": aether.Reaction(fn=lambda _ev, data, _ctx: aether.Outcome(data=data, reply=data)),
    })}))
elif kind == "event":
    # An event manager answers no calls, so it reports whom it heard to the thrall "log".
    aether.run_event(aether.def_event("", {"reporter": aether.Handler(handle_event=tell_log)}))
else:
    aether.run(aether.def_thrall("", init, {
        "whoami": whoami, "order": order, "notes": notes, "call": call, "cast": cast, "cast_confirmed": cast_confirmed,
        "raw": raw, "listen": listen, "append": append, "kvput": kvput, "spawn": spawn, "stop": stop,
        "replay": replay, "keyInChild": key_in_child, "epoch": epoch,
    }, {"note": note, "report": report, "die": die}, idempotent=True))
