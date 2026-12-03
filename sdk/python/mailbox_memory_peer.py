"""The thrall of the mailbox memory test (mailbox_test.MailboxMemoryTest), run as a process of its
own so that its resident set can be measured apart from the test's.

Its hold call keeps the mailbox busy until the process receives SIGUSR1, so a flood the test
publishes meets a held mailbox however long publishing takes, and the test opens the mailbox only
once the whole flood has been accounted for.
"""

import asyncio
import resource
import signal
import sys

import aether


class _Gate:
    """What the hold call waits for: opened by SIGUSR1, from the test."""

    def __init__(self) -> None:
        self._opened: asyncio.Event | None = None

    def install(self) -> None:
        """Create the event in the thrall's running loop and open it on SIGUSR1."""
        self._opened = asyncio.Event()
        asyncio.get_running_loop().add_signal_handler(signal.SIGUSR1, self._opened.set)

    async def wait(self) -> None:
        await self._opened.wait()


_gate = _Gate()


def init(_ctx):
    _gate.install()
    return {"ticks": 0}


async def hold(_payload, state, _ctx):
    await _gate.wait()
    return "released", state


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
        handle_call={"hold": hold, "ticks": ticks, "mem": mem},
        handle_cast={"tick": tick},
    ))
