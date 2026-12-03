"""The cross-language test peer, Python flavour. See README.md in this directory."""

import asyncio
import os
import resource
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "sdk", "python"))

import aether  # noqa: E402


def init(_ctx):
    return {"balance": 3, "writes": 0, "ticks": 0}


def balance(_payload, state, _ctx):
    return state["balance"], state


def withdraw(payload, state, _ctx):
    amount = payload["amount"]
    if amount > state["balance"]:
        raise aether.Refuse("insufficient_funds", f"the balance is {state['balance']}, the withdrawal {amount}")
    nxt = {**state, "balance": state["balance"] - amount}
    return nxt["balance"], nxt


def broken(_payload, _state, _ctx):
    raise RuntimeError("disk on fire")


async def hold(payload, state, _ctx):
    await asyncio.sleep(payload["ms"] / 1000)
    return "released", state


def write(_payload, state, _ctx):
    nxt = {**state, "writes": state["writes"] + 1}
    return nxt["writes"], nxt


def writes(_payload, state, _ctx):
    return state["writes"], state


def bulk(payload, state, _ctx):
    return "x" * payload["bytes"], state


async def relay(payload, state, ctx):
    try:
        reply = await ctx.call(payload["target"], payload["op"], payload.get("payload"),
                               timeout=payload.get("timeout_ms", 2000) / 1000, app=payload["app"])
        return {"ok": True, "payload": reply}, state
    except aether.CallError as err:
        return {"ok": False, "typed": True, "type": err.type, "code": err.code, "message": err.message,
                "retryable": err.retryable, "overloaded": aether.is_overloaded(err), "text": str(err)}, state
    except Exception as err:  # noqa: BLE001
        return {"ok": False, "typed": False, "text": str(err)}, state


def tick(_payload, state, _ctx):
    return {**state, "ticks": state["ticks"] + 1}


def ticks(_payload, state, _ctx):
    return {"ticks": state["ticks"]}, state


def mem(_payload, state, _ctx):
    # The standard library has no portable reading of the current resident set, so the peer reports
    # its peak, which bounds the current one: what a memory test wants to hold under a limit anyway.
    # ru_maxrss is in bytes on macOS and in kilobytes on Linux.
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return {"rss_bytes": peak if sys.platform == "darwin" else peak * 1024}, state


if __name__ == "__main__":
    aether.run(aether.def_thrall(
        name="",  # taken from AETHER_NAME
        init=init,
        handle_call={"balance": balance, "withdraw": withdraw, "broken": broken, "hold": hold,
                     "write": write, "writes": writes, "bulk": bulk, "relay": relay,
                     "ticks": ticks, "mem": mem},
        handle_cast={"tick": tick},
    ))
