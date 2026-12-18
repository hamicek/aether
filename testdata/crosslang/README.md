# Cross-language peers

The same small thrall written against the TypeScript SDK (`peer.ts`) and the Python SDK
(`peer.py`). Tests start them as real processes on a real bus to prove that what one SDK puts on
the wire, another reads - in particular a refusal (error type `refused` with a stable `code`), a
call dropped past its deadline (`deadline_exceeded`) and a call refused by a full mailbox
(`overloaded`).

Both peers answer the same operations, so a test can treat them interchangeably:

| op | kind | payload | reply |
|---|---|---|---|
| `balance` | call | - | the balance (starts at 3) |
| `withdraw` | call | `{amount}` | the new balance, or a refusal `insufficient_funds` |
| `broken` | call | - | an ordinary handler error (`disk on fire`) |
| `hold` | call | `{ms}` | `"released"` after holding the mailbox for `ms` |
| `write` | call | - | how many times `write` has run, including this one |
| `writes` | call | - | how many times `write` has run |
| `bulk` | call | `{bytes}` | a string of that many bytes (to produce a reply too large for the bus) |
| `tick` | cast | - | counts the cast |
| `ticks` | call | - | `{ticks}`: how many `tick` casts have been handled |
| `mem` | call | - | `{rss_bytes}`: the resident memory of the process; the Python peer reports its peak (`ru_maxrss`), which bounds the current one |
| `relay` | call | `{app, target, op, payload, timeout_ms}` | what the peer saw when it made that call itself |

`relay` is how a test puts the peer on the calling side: its reply is `{ok: true, payload}` or
`{ok: false, typed, type, code, message, retryable, overloaded, text}`, where `typed` says whether
the SDK surfaced its typed call error and `overloaded` is the answer of the SDK's own overload check
(`isOverloaded` / `is_overloaded`).

`relay` is also how a test holds a peer's mailbox for exactly as long as it needs: the peer relays a
call to a subject the test answers only when it lets go, so the relay keeps the handler busy until
then. `hold` keeps it for a fixed time instead, which a test that has to act while the mailbox is
full cannot rely on.

A peer takes its limits from the environment like any other thrall: start it with
`AETHER_MAILBOX_MAX` (and `AETHER_MAILBOX_MAX_BYTES`) for a small mailbox, and with
`AETHER_HEARTBEAT_INTERVAL_MS=100` to read its mailbox from the heartbeat without waiting.

Used by `sdk/go/thrall/crosslang_test.go` (which has a Go flavour of the peer, `goPeerDef`, with the
operations its tests need), `sdk/ts/src/dispatch.test.ts` and `sdk/python/dispatch_test.py`. They
are started with the environment a lord injects (`AETHER_NATS_URL`, `AETHER_APP`, `AETHER_NAME`).

## The identity probe

`identity.ts` and `identity.py` are the TypeScript and Python flavours of the program that
`internal/lord/identity_e2e_test.go` runs as every thrall of a node with identities. They do as they are
told, including what a hostile thrall would do past the SDK, straight on its connection: `raw` publishes
any bytes on any subject with any reply, `listen` subscribes anywhere, and both answer what the server had
to say. `internal/lord/identity_crosslang_test.go` runs the Go suite with each of them, and one node where
all three languages call each other.

`PROBE_KIND=fsm` makes the probe a state machine (`whoami`, `note`, `notes`) and `PROBE_KIND=event` an
event manager, which reports whom it heard to the thrall `log`. They need bun and a python with nats-py
and nkeys.
