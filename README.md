# aether

[![CI](https://github.com/hamicek/aether/actions/workflows/ci.yml/badge.svg)](https://github.com/hamicek/aether/actions/workflows/ci.yml)

A polyglot distributed actor/OTP runtime over NATS. A **lord** (supervisor) spawns
**thralls** (genservers) as OS processes and lets them communicate in the **ether** (NATS).

**Docs and landing page: https://hamicek.github.io/aether/**

![The aether model: a lord supervises thralls in Go, TypeScript and Python; they communicate over the ether bus with call and cast](docs/diagrams/aether-model.svg)

## What it's for

You have a handful of long-running programs - a device driver, a worker pool, an API gateway, a
background service - that need to **talk to each other reliably and stay alive**. Wiring that up by
hand usually means gluing together a process manager, a message broker with hand-written reconnect
logic, and your own restart/health/shutdown handling. And when one piece leaks memory or hangs, it
often drags the rest down with it.

aether gives you that plumbing as **one small binary**. It starts your programs as **isolated OS
processes**, watches them, **restarts** them when they crash (per a policy you choose), **drains**
them gracefully on shutdown, and lets them talk over NATS with simple `call` / `cast` messages. A
crash or a leak in one process does not take the others down. And it works the same whether your
programs are **Go, TypeScript, or Python**.

In short: **OTP-style supervision and messaging, over real OS processes, across languages** - without
adopting Erlang, a sidecar, or Kubernetes.

**Reach for aether when you have:**
- **tens** of long-running processes (not millions of tiny ones),
- that must be **supervised** (started, watched, restarted, drained) and **isolated** (one crash does
  not sink the rest),
- possibly written in **different languages**, and
- need **reliable messaging** (sync request/reply, fire-and-forget, optional durable delivery).

Typical shapes: protocol/device drivers feeding a gateway (IoT / edge / SCADA-style), a pool of
workers behind an ingress, or edge sites that must keep running while disconnected from a central hub.
**Concrete shapes and runnable examples: [USE-CASES.md](./USE-CASES.md).**

![Edge / SCADA site: devices behind a protocol feed a driver, which feeds a site thrall on a serialized mailbox; a threshold alarm reads it and an SSE edge pushes live to a browser, all supervised by the lord](docs/diagrams/aether-scada.svg)

**It is not a BEAM replacement:** if you need millions of cheap in-VM actors in one language, reach
for Erlang/Elixir. aether is **OTP-inspired, not OTP** - it trades that scale for real OS-process
isolation and polyglot freedom.

## For OTP folks

If you know OTP, that is all you need: the **lord** is a **supervisor**, a **thrall** is a
**GenServer** (or a `gen_statem` / `gen_event` behaviour), and the **ether** is the message
transport. The names are flavor; the model is plain supervision-and-genservers, here over NATS and
across languages. The goal is an SDK that makes it very easy to write thralls and run a lord.

Full design: [DESIGN.md](./DESIGN.md). License: [MIT](./LICENSE). Contributing:
[CONTRIBUTING.md](./CONTRIBUTING.md). Roadmap and deliberately deferred work: [ROADMAP.md](./ROADMAP.md).

This README tracks `main`; for tagged, versioned changes see [Releases](https://github.com/hamicek/aether/releases) (latest **v0.11.0**).

## Glossary

| term | meaning | OTP counterpart |
|---|---|---|
| **ether** | the bus - embedded NATS or an external cluster | message transport |
| **lord** | the supervisor - spawns and watches thralls, restarts them per strategy | Supervisor |
| **thrall** | the genserver - state + serialized message processing | GenServer |

## Features

Everything below is implemented and exercised for real (see the manifests in `examples/counter/`).

| Area | Status | Detail |
|---|---|---|
| **Spawn** | ✅ | The lord starts thralls as OS processes, injects the `AETHER_*` env, watches their exit code |
| **Polyglot SDK** | ✅ | **TS/Bun**, **Python**, **Go** - the same wire contract, indistinguishable to the lord. A thin **C#** client (consume + cast + durable mailbox) for data-processing thralls - see `sdk/csharp` and `examples/csharp-consumer` |
| **Messaging** | ✅ | `call` (sync request/reply), `cast` (fire-and-forget), a serialized mailbox |
| **Thrall identities** | ✅ | opt-in for the whole app -> each thrall has a key of its own, may call only what the manifest lists, and a handler knows for certain who is calling (`ctx.Caller()`). The runtime's own state is out of every thrall's reach. Embedded bus; Go, TypeScript and Python - see [Thrall identities](#thrall-identities) |
| **Bounded mailbox** | ✅ | every thrall's mailbox is bounded by a count and bytes (default 10,000 messages, 64 MiB, per thrall in the manifest): a call to a full mailbox is refused at once with the retryable `overloaded` error (503 at the ingress), a cast is dropped and counted; visible in `ps`, `describe`, metrics, fleet health and the dashboard. Go + TS + Python - see [Overload](#overload-bounded-mailbox) |
| **Client** | ✅ | calling a thrall needs only a NATS connection: `thrall.NewClient` / `new Client` / `aether.Client` work outside a handler, address a thrall in another app, carry a trace and an idempotency key; Go adds the typed `CallInto[T]`. Go + TS + Python - see [Calling a thrall](#calling-a-thrall-the-client) |
| **Typed refusals** | ✅ | `Refuse(code, message)` from a handler -> the caller gets a typed error with a stable machine code, told apart from a failure by type, not by message text; a refusal is not the thrall's last error. Go + TS + Python - see [Refusing a request](#refusing-a-request) |
| **Call deadline** | ✅ | every call says when its caller stops waiting; a thrall drops an expired call instead of executing it later (`aether_expired_total`). Go + TS + Python - see [Calling a thrall](#calling-a-thrall-the-client) |
| **Wait for the target** | ✅ | opt-in per call: a call to a thrall that has not subscribed yet (the lord starts thralls concurrently) is retried, only while it fails with "no responders", so nothing runs twice; bounded by a maximum wait and, from a handler, by the deadline of the message being handled. `aether call --wait`. Go + TS + Python - see [Calling a thrall](#calling-a-thrall-the-client) |
| **Behaviours** | ✅ | GenServer thrall (`Def` / `defThrall`), a state-machine thrall (`FSM` / `defFSM`, a gen_statem analogue - see [State machine](#state-machine-fsm-behaviour)) and an event manager (`EventManager` / `defEvent`, a gen_event analogue - see [Event manager](#event-manager-gen_event-behaviour)) |
| **Supervision** | ✅ | `one_for_one`, `one_for_all`, `rest_for_one` + a restart-intensity window + backoff; `on_give_up = "exit"` ends the node (exit status 3) when a thrall is given up on, for the supervisor above to restart it |
| **Graceful drain** | ✅ | `ctl:drain` -> the thrall stops reading, finishes every message its mailbox had admitted (a durable thrall: the cast in hand, the rest of its batch is redelivered) -> `terminate` -> escalation to SIGTERM/SIGKILL |
| **Lord-liveness fencing** | ✅ | no thrall survives its lord: every thrall verifies a KV lease and self-terminates when its lord dies, even on an external SIGKILL where the process-group kill never runs |
| **Observability** | ✅ | Structured logs (lord + all SDKs), a Prometheus `/metrics` endpoint, heartbeat miss detection, cross-process tracing - see [Observability](#observability) |
| **Fleet health** | ✅ | `[observability] fleet_health` -> each lord publishes a curated health summary on `aether._fleet.>`; `aether fleet` aggregates a view of every lord across the bus, cluster, or leaf sites (opt-in, mechanism not domain; supervision stays node-local) - see [Observability](#observability) |
| **Self-description** | ✅ | Every thrall reports its ops (derived from its handler maps), self-declared version, and last error on the heartbeat; `aether describe` shows it, and `[[thrall]] metadata` adds operator deployment tags - see [Observability](#observability) |
| **Durable mailbox** | ✅ | `durable=true` -> casts survive a thrall crash (JetStream). A slow handler is reported in progress instead of redelivered, and a cast that keeps crashing the thrall is given up as poison after `max_deliver` handler starts. TS + Python + Go. What survives a *restart*: see [Durability](#durability) |
| **Confirmed cast** | ✅ | send returns only once the durable mailbox stored the message, so the sender learns about a loss. TS + Python + Go. See [Confirmed cast](#confirmed-cast) |
| **Event-sourced rebuild** | ✅ | `event_log=true` -> `Append` events to a retention log, `Rebuild` state from it in init - **state survives a restart** by replaying the log, not a snapshot. See [Event-sourced rebuild](#event-sourced-rebuild) |
| **External NATS** | ✅ | `mode="external"` is purely a config switch - the same stack against a real cluster |
| **Embedded leaf spoke** | ✅ | `[nats.leaf]` -> the embedded bus joins a hub as a leaf node, bound into its site's account with its own JetStream domain; a single-binary site, no spoke NATS config - see [Multi-node](#multi-node-and-isolation) |
| **Secured bus** | ✅ | `[nats.security]` -> a networked embedded bind with server TLS + mandatory nkey; one shared identity or three least-privilege roles (lord/thrall/operator) whose permissions keep `aether._lord.>` node-local against mistakes (not yet against a deliberate misuse of a role identity); credential rotation without downtime via `SIGHUP` - see [Security](#security) |
| **Singleton** | ✅ | `scope="singleton"` -> a distributed KV-CAS lock: **at most one _live_ instance within the app** (overlap bounded by the lock TTL), not a strict single-writer - see [Singleton fencing](#singleton-fencing-liveness-not-write-exclusivity) |
| **Dynamic supervisor** | ✅ | `ctx.StartChild(spec)` / `ctx.StopChild(name)` -> spawn/stop thralls at runtime (from a `cmd` or an `exec` argv), supervised one_for_one, outside manifest groups; idempotent on name |
| **Start without a shell** | ✅ | `exec = ["prog", "arg"]` -> the lord runs a thrall directly, no `sh`; `launcher = [...]` puts the deployment's own program (a sandbox, say) in front of every thrall, which learns the thrall's name and cannot be bypassed - see [Starting a thrall without a shell](#starting-a-thrall-without-a-shell) |
| **HTTP edge (ingress)** | ✅ | `[[edge.http]]` -> a built-in HTTP server maps routes to a thrall op (call/cast) with no code, supervised as a singleton thrall - see [HTTP edge](#http-edge-ingress) |
| **HTTP ingress for web thralls** | ✅ | `http-ingress` -> a Host-routed front door: forwards a whole HTTP request as one call to a **web thrall** (a thrall that *is* the web server and owns no port), with timeouts, a connection cap, a body limit the bus can carry, serve-stale routing and trustworthy client facts - see [HTTP ingress for web thralls](#http-ingress-for-web-thralls) |
| **Concurrent web thrall** | ✅ | a web thrall written as `Serve` handles up to `Concurrency` requests at once (default 32) over a value built once and shared; `Handle` stays serialized and threads its state. Queued requests expire by their deadline, drain waits for in-flight ones, the heartbeat reports `in_flight`. Go + TS + Python - see [HTTP ingress for web thralls](#http-ingress-for-web-thralls) |
| **Let it crash** | ✅ | `Escalate(reason)` from a handler -> typed OTP crash: the thrall exits abnormally and the lord restarts it through `init` per policy, no manual `panic`/`os.Exit`. A Go panic crashes an ordinary thrall the same way (the caller is answered first); a web thrall contains it as a 500. Go + TS + Python - see [A thrall in TS](#a-thrall-in-ts-example) |
| **Idempotence** | ✅ | opt-in per thrall -> dedup a call/cast by an idempotency key: a duplicate cast is skipped, a duplicate call returns the first reply. In-memory (the thrall's lifetime), complements the event-log command-key. Go + TS + Python - see [Durability](#durability) |

Restart policy per thrall: `permanent` / `transient` / `temporary`.

Dynamic children live only in the running lord and do **not** survive a lord restart by
design - re-establishing them is the owner's job, not the lord's. Because `StartChild` is
idempotent on name, a supervising thrall can re-spawn its children blindly from its own
`init` (and re-apply on demand) with no duplicates. Runnable demo:
`examples/dynamic-topology/` (Go/TS/Python); rationale in `DESIGN.md` section 12.

## Layout

```
cmd/aether/           CLI: up | ps | events | fleet | cast | call
cmd/http-ingress/     HTTP ingress for web thralls: Host -> thrall, one request = one call (an edge thrall)
internal/
  ingress/            the ingress itself: handler, limits, route providers (static file, site-registry),
                      request facts, access log
  ether/              embedded NATS / external connection (mode switch, incl. [nats.leaf], [nats.security])
  lord/               supervisor: manifest, supervisor loop, restart strategies,
                      graceful drain, durable stream provisioning, singleton lock
  registry/           JetStream KV registry (name -> pid/status)
  singleton/          distributed lock over KV (Create/CAS) - one instance within the app
  fleet/              fleet health payload + aggregator (network-wide runtime view across lords)
  obs/                structured logging + the metric registry (Prometheus exposition)
  soak/               bounded latency/leak metric primitives for the soak suite
  identity/           thrall identities, client side: the rules of `calls`, the key from the environment
  wire/               envelope + subject/stream conventions (Go side, shared with the SDKs)
sdk/ts/               @hamicek/aether (Bun/TS): defThrall/start + defFSM/startFSM + defEvent/startEvent, call, cast, Client (calling from anywhere)
sdk/python/           aether.py: def_thrall/start/run + FSM/start_fsm/run_fsm + def_event/start_event/run_event, Client
sdk/go/thrall/        thrall.Def[S]/Start (GenServer) + thrall.FSM[D]/StartFSM (state machine) + thrall.EventManager/StartEvent (event manager) + thrall.Client/CallInto (calling from anywhere) + the re-exported wire contract
testdata/wire/        golden envelopes shared by the Go/TS/Python/C# parity tests (the wire contract's drift check)
testdata/crosslang/   the same test thrall in TS and Python, for the cross-language round trip
sdk/csharp/           Aether: thin C# client (envelope + subjects + Cast + Consume/durable mailbox + heartbeat), not a full SDK
examples/counter/     counter (TS/Py/Go) + gateway + a manifest per scenario
examples/fsm/         state-machine (FSM) behaviour demo - a turnstile
examples/eventbus/    event-manager (gen_event) behaviour demo - one event, many handlers
examples/eventsourced/ event-sourced rebuild demo - state that survives a restart
examples/dynamic-topology/ dynamic children re-established by their owner after a lord restart
examples/webserver/   built-in HTTP edge (ingress) - routes mapped to a thrall op, no code
examples/webserver-custom/ custom edge via the SDK helper (StartEdge), alongside the ingress
examples/http-ingress/ a web thrall (blog) behind cmd/http-ingress - "a thrall is the web server"
examples/live-dashboard/ live push to the browser over SSE, subject-scoped per client
examples/tracing/     trace propagation across call/cast hops
examples/identity/    thrall identities: who may call whom, and who is calling
examples/fencing-token/ write-side fencing token (ctx.SingletonEpoch) against a resource
examples/hub-spoke-spike/ multi-node hub + isolated sites (leaf nodes) - see Multi-node below
examples/nats-leaf/    embedded spoke joined to a hub via [nats.leaf] - single-binary site
examples/csharp-consumer/ polyglot roundtrip Go -> C# -> Go: a C# transformer on the thin C# client
examples/session-scada/ typed protocols (session types) between thralls - CI slice (AE-090)
scripts/soak.sh       run the soak/chaos suite (out of CI)
scripts/durable-perf.sh durable cast drain throughput harness (out of CI) - examples/durable-perf/
```

## Subject convention

```
aether.<app>.<name>.call     # request/reply (call)
aether.<app>.<name>.cast     # fire-and-forget (cast); for durable thralls a JetStream stream captures it
aether.<app>.<name>.info     # out-of-band (timers, notifications)
aether._lord.<name>.ctl      # lord -> thrall (drain / shutdown / ping)
aether._lord.<name>.hb       # thrall -> lord (heartbeat)
aether._lord.events          # lifecycle stream (spawned/ready/down/restarting/...)
aether._fleet.<app>.<lord>   # curated fleet health summary a lord publishes about itself (opt-in)
aether_<app>_<name>          # JetStream stream for the durable mailbox (dots -> underscores)
```

With [thrall identities](#thrall-identities) on, the subjects also name the caller and the operation,
so the server can check both: `aether.<app>.<name>.call.<caller>.<op>` (the same for `cast`) and
`aether._lord.ctl.<caller>`.

## CLI

```bash
aether up -f <manifest>          # bring up the ether + the lord per the manifest
aether ps [--url <nats>]         # a table of thrall status, mailbox depth/limit and version from the KV registry
aether describe <name> [--json]  # one thrall's full record: ops, version, mailbox, overload, metadata, last error
aether events [--url <nats>]     # the live lifecycle stream
aether fleet [--url <nats>] [--watch]  # network-wide fleet health across lords (opt-in)
aether cast <name> <op> [json]   # send a cast to a thrall (invalid JSON fails before anything is sent)
aether call <name> <op> [json]   # send a call and print the reply (same payload check)
aether call --wait 10s <name> <op>  # ... waiting up to 10 s for the thrall to come up on the bus
```

In embedded mode `ps`/`events`/`cast`/`call` connect via `.aether-endpoint`
(written by `aether up`); against an external cluster via `--url`. For a secured
external bus (server TLS + nkeys) pass `--ca <file>` / `--nkey <seed>` (or the
`AETHER_NATS_CA` / `AETHER_NATS_NKEY_SEED` env); each layers flag > `.aether-endpoint`
> env. Against a secured cluster `aether up` writes the credential paths into
`.aether-endpoint`, so the other tools pick them up automatically. On a node with
[thrall identities](#thrall-identities) they connect as the operator, with the key `aether up` left
beside the endpoint file; they have to run in the node's directory as a user who may read it.

`ps`, `describe`, `fleet`, `events` and the error of a failed `call` print what thralls report
(names, versions, op names, metadata, the last error, the error reply) with every control character
replaced by `?`, so a thrall cannot send escape sequences or forged rows to the operator's terminal.
The reply payload of `call` and `describe --json` are machine output for tools like `jq` and are
printed as they are.

`aether call --wait <duration>` waits for a thrall that is not up yet - while the lord is still
starting it, say - and says once on stderr that it is waiting; only "no responders" is retried (see
[Calling a thrall](#calling-a-thrall-the-client)). It waits for the thrall, not for the bus: the bus
must already be reachable. In embedded mode that means `aether up` has started it and written
`.aether-endpoint`, so a script that runs `aether up &` and calls at once has to wait for that file
first; a stale `.aether-endpoint` left by an `aether up` that was killed points to a bus that is gone.

## A thrall in TS (example)

```ts
import { defThrall, start } from "@hamicek/aether";

const counter = defThrall<number>({
  name: process.env.AETHER_NAME ?? "counter",
  init: () => 0,
  handleCall: { get: (_p, s) => [s, s] },        // [reply, newState]
  handleCast: { inc: (_p, s) => s + 1, dec: (_p, s) => s - 1 },
  terminate: (reason, s) => console.log(`counter exiting (${reason}), last value = ${s}`),
});

await start(counter);
```

The same thrall also exists in `counter_py.py` (Python) and `counter_go.go` (Go) - functionally
identical. Durability is purely a manifest concern (`durable = true`), not thrall code.

**Let it crash.** A returned/thrown error means "this request failed, but I'm fine" (the caller gets
an error reply, the thrall keeps its state). To ask for the OTP *let it crash* instead, escalate -
the thrall exits abnormally and the lord restarts it through `init` per its restart policy, no manual
`panic`/`os.Exit` in your handler. A call caller gets a distinguishable `"escalated"` error reply
before the crash rather than waiting out its timeout.

```ts
import { escalate } from "@hamicek/aether";
handleCast: { withdraw: (amt, s) => { if (amt > s) escalate("balance underflow"); return s - amt; } }
```
```go
return s, thrall.Escalate("balance underflow")     // Go
```
```python
raise aether.Escalate("balance underflow")         # Python
```

A **panic** in a Go handler (a bug, not a choice) follows the same road for an ordinary thrall: the
process still crashes and is restarted through `init` - its state can no longer be trusted - but
the caller of the panicking call gets the `"escalated"` reply at once, and the panic is logged with
its trace and stack and reported as the thrall's last error. A **web thrall** is the exception: it
contains the panic and answers that one request with a 500 (see
[HTTP ingress for web thralls](#http-ingress-for-web-thralls)). Rationale: [DESIGN.md §8](./DESIGN.md).

### Refusing a request

A third outcome sits beside "it worked" and "it failed": the thrall is healthy and the answer is
**no**, because a rule of its domain forbids the request. Refuse with a stable machine **code** (part
of the thrall's contract - callers branch on it) and a human **message** (free to reword):

```ts
import { refuse } from "@hamicek/aether";
handleCall: { withdraw: (amt, s) => { if (amt > s) refuse("insufficient_funds", `the balance is ${s}`); return [s - amt, s - amt]; } }
```
```go
return nil, s, thrall.Refuse("insufficient_funds", "the balance is 3")     // Go
```
```python
raise aether.Refuse("insufficient_funds", "the balance is 3")              # Python
```

The caller gets a typed error and never has to read the message to decide:

```go
switch thrall.RefusalCode(err) {              // "" when err is not a refusal
case "insufficient_funds": // 409, show the rule
case "":                   // a failure or a transport error: 502
}
var ce *thrall.CallError                      // or the full error: Type, Code, Message, Retryable
if errors.As(err, &ce) && ce.Refused() { ... }
```
```ts
if (err instanceof CallError && err.refused) { /* err.code, err.reason */ }
```
```python
except aether.CallError as err:               # a RuntimeError, str(err) == "<type>: <message>"
    if err.refused: ...                       # err.code, err.message
```

A refusal is a normal outcome, not a fault: the state is left as it was, it is **not** the thrall's
`last error` in `aether describe`, and it counts as a processed message. It always carries a code
(an empty one becomes `refused`), so an empty `RefusalCode` reliably means "not a refusal". It is also never forwarded
implicitly - a handler that returns a downstream call's error produces a plain `handler_error` even
if the downstream thrall refused; to pass a refusal on, refuse again with its code (`DESIGN.md` §8).

### Calling a thrall (the client)

Calling needs nothing but a NATS connection - no lord, no injected environment, no running thrall.
A gateway, a CLI, a test or a shared library all use the same client a handler's `ctx.call` is
built on:

```go
c := thrall.NewClient(nc, "ujito")                                   // addresses app "ujito" by default
stav, err := thrall.CallInto[StavReply](c, "denik", "stav", req, 3*time.Second)
doc, err := thrall.CallInto[GetReply](c, "store", "get", get, 2*time.Second,
    thrall.InApp("ae"), thrall.WithTrace(trace), thrall.WithIdempotencyKey(key))
```
```ts
const c = new Client(nc, "ujito");
const doc = await c.call<GetReply>("store", "get", get, { app: "ae", trace, idempotencyKey: key, timeoutMs: 2000 });
```
```python
c = aether.Client(nc, "ujito")
doc = await c.call("store", "get", get, app="ae", trace=trace, idempotency_key=key, timeout=2.0)
```

`InApp` / `app` reaches a thrall deployed in another app namespace (a shared service). In Go,
`CallInto` takes any `thrall.Caller` - a `*Client` or a handler's `*Ctx` - so a library written
against `Caller` propagates the trace when called from a handler and works standalone otherwise.
A call fails either with the typed `CallError` (the target answered with an error) or with the NATS
error (no answer: timeout, no responders). Code that genuinely works at the envelope level (a test
double answering as a thrall) gets the wire types from the Go SDK - `thrall.Envelope`,
`thrall.WireError`, `thrall.CallSubject`, `thrall.OKReply`, `thrall.ErrorReply` - instead of
mirroring them.

**Deadline.** Every call carries the instant its caller stops waiting (`now + timeout`). A thrall
that only gets to the call after that - it was queued behind a slow handler - **drops** it instead
of executing a request nobody is waiting for; otherwise the caller's retry would run the write
twice. The drop is logged, counted in `aether_expired_total{name}`, and answered with a retryable
`deadline_exceeded`. The deadline is judged with a 250 ms clock-skew tolerance
(`AETHER_DEADLINE_SKEW_MS`, `0` = exact) - zero skew on one host, NTP-level skew across nodes. It
narrows the double-write window, it does not close it (a handler that started just in time still
finishes late): pair it with an idempotency key where a duplicate write would hurt. Details in
`DESIGN.md` §9c.

**Waiting for the target.** The lord starts its thralls concurrently, so a thrall that calls
another right after it starts may find nobody subscribed yet: the call fails at once with "no
responders". Instead of a retry loop in every thrall, a call can be asked to wait for its target -
here a console (a client, outside any handler) that tells its user the system is still starting:

```go
reg, err := thrall.CallInto[Registry](client, "registry", "list", nil, 2*time.Second,
    thrall.WithWaitForTarget(30*time.Second),
    thrall.OnWaitingForTarget(func(target string, waited time.Duration) { /* "still starting..." */ }))
```
```ts
const reg = await client.call<Registry>("registry", "list", {}, { timeoutMs: 2000, waitForTargetMs: 30_000,
  onWaitingForTarget: (target, waitedMs) => { /* "still starting..." */ } });
```
```python
reg = await client.call("registry", "list", timeout=2.0, wait_for_target=30.0,
                        on_waiting_for_target=lambda target, waited: ...)
```

Only "no responders" is retried - it means nobody received the message, so nothing can run twice.
A timeout, an error reply (a refusal, `overloaded`) or any other failure is returned as it
happens, never retried. Every attempt is a fresh call with its own timeout; the wait is on top of
it. The pause between attempts is 100 ms, doubling up to 1 s; the last one is cut short so the last
attempt is made when the wait ends, and if that one finds no target either, the call fails with the
same "no responders" error as without the option. The notification may be async (TS, Python); it
is awaited, and what it throws ends the call. The same option works from a handler (`ctx`), where
the wait also ends at the deadline of the message being handled. **A handler that waits blocks its
thrall's mailbox**: the thrall handles no other message meanwhile, and a drain waits for it too, so
keep the wait short there, or call from `init` or outside the handler. Across a leaf node and a hub
a missing target may surface as a timeout rather than as "no responders"; such a call is not retried
(the safe direction). A cast takes no such option: a publish never learns whether anybody received
it. The C# client does not have it.

**Work in the background.** A goroutine, a timer or a task that a thrall runs beside its handlers
calls through the `Ctx` that `init` got: keep it for the thrall's whole life, it belongs to no
message. Every call or cast through it starts a trace of its own, and a wait for a target lasts as
long as it was asked to. A handler's `ctx` belongs to the one message it handles, so use it for work
that is part of that message: it keeps the message's trace even after the handler has returned, but a
wait for a target through it ends at that message's deadline.

## State machine (FSM) behaviour

Alongside the GenServer thrall, a thrall can be a **finite state machine** - aether's analogue
of OTP's `gen_statem`. Instead of a state field and a `switch` in a cast handler, you declare
named states and per-op reactions; the SDK dispatches an event to the current state's reaction,
applies the transition, and serializes everything through the same mailbox (so the machine's
data needs no locks). Reactions may carry a **guard**, and a state may arm a **state timeout**.
Events are ordinary call/cast, so an FSM thrall interoperates with any caller; a reserved
`_state` call op reports the current state.

```go
fsm := thrall.FSM[int]{
  Name: "turnstile", Initial: "locked",
  Init: func(*thrall.Ctx) (int, error) { return 0, nil },
  States: map[string]thrall.State[int]{
    "locked": {On: map[string]thrall.Reaction[int]{
      "coin": {Fn: func(_ thrall.Event, pushes int, ctx *thrall.Ctx) (thrall.Outcome[int], error) {
        return thrall.Outcome[int]{Next: "unlocked", Data: pushes}, nil
      }},
    }},
    "unlocked": {
      On: map[string]thrall.Reaction[int]{
        "push": {Fn: func(_ thrall.Event, pushes int, ctx *thrall.Ctx) (thrall.Outcome[int], error) {
          return thrall.Outcome[int]{Next: "locked", Data: pushes + 1, Reply: pushes + 1}, nil
        }},
        "autolock": {Fn: func(_ thrall.Event, pushes int, ctx *thrall.Ctx) (thrall.Outcome[int], error) {
          return thrall.Outcome[int]{Next: "locked", Data: pushes}, nil
        }},
      },
      Timeout: &thrall.StateTimeout[int]{After: 5 * time.Second, Op: "autolock"}, // idle -> autolock
    },
  },
}
thrall.StartFSM(fsm)
```

An event with no reaction in the current state is rejected (`no_transition`), not silently lost.
The FSM is deliberately domain-neutral - a lifecycle/alarm automaton is built *on top* of it, not
inside it. Mirrored in all three SDKs (`startFSM`/`defFSM` in TS, `start_fsm`/`FSM` in Python).
Runnable demo: `examples/fsm/`.

## Event manager (gen_event) behaviour

The third behaviour is an **event manager** - aether's analogue of OTP's `gen_event`. Instead of
one state and one handler, you register several named **handlers**; one incoming event (an async
`cast` to the manager's name) is dispatched to **every** handler, in registration order, on the
same serialized mailbox - so handlers see events in a stable order and each keeps its own state.
That is what raw NATS fan-out (N independent subscribers) does not give: co-located, ordered
handlers. A handler that throws is logged and skipped, so the others still run.

```ts
import { defEvent, startEvent } from "@hamicek/aether";

const alarms = defEvent({
  name: "alarms",
  handlers: {
    audit: {                                     // counts every alarm in its own state
      init: () => ({ count: 0 }),
      handleEvent: (ev, s: { count: number }, ctx) => {
        const count = s.count + 1;
        ctx.log.info("alarm audited", { op: ev.op, total: count });
        return { count };
      },
    },
    pager: {                                     // reacts only to a hot temperature
      init: () => ({}),
      handleEvent: (ev, s, ctx) => {
        const p = (ev.payload ?? {}) as { celsius?: number };
        if (ev.op === "temp_high" && (p.celsius ?? 0) >= 80) ctx.log.warn("would page on-call");
        return s;
      },
    },
  },
});

await startEvent(alarms);
```

Events are async: a `call` to an event manager is answered with an error rather than a silent
timeout (synchronous events and runtime add/remove of handlers are deliberate follow-ups). Mirrored
in all three SDKs (`startEvent`/`defEvent` in TS, `start_event`/`def_event` in Python,
`StartEvent`/`EventManager` in Go). Runnable demo: `examples/eventbus/`.

## Manifest (example)

```toml
app = "demo"
strategy = "one_for_one"                 # | one_for_all | rest_for_one
restart_intensity = { max = 3, within_ms = 5000 }
# on_give_up = "exit"                    # after giving up on a thrall: continue (default) | exit the node

# launcher = ["/usr/local/bin/sandbox", "--"]  # put this program in front of every thrall (see below)

[nats]
mode = "embedded"                        # | external (+ url = "nats://...")
# store_dir = "./.aether-store"          # embedded only: persist the durable mailbox across restarts

[[thrall]]
name = "counter"
cmd  = "bun run ./counter.ts"            # a shell command (sh -c) ...
# exec = ["bun", "run", "./counter.ts"]  # ... or an argv run directly, without a shell
restart = "permanent"                    # | transient | temporary
scope   = "local"                        # | singleton
durable = false                          # true -> cast over JetStream
# fencing = false                        # opt out of lord-liveness fencing (see below)
# mailbox_max = 10000                    # mailbox bound in messages (default 10000)
# mailbox_max_bytes = 67108864           # ... and in bytes (default 64 MiB)
# max_deliver = 5                        # durable only: handler starts before a cast is given up as poison
# calls  = ["ledger:append", "audit"]    # with [identity] on: whom it may call (see Thrall identities)
# grants = ["kv", "spawn"]               # with [identity] on: JetStream/KV of the app, children
```

**When the lord gives up.** A thrall started more than `max` times within `within_ms` is not
restarted again (logged, `aether_gave_up_total`, a `gave_up` event). By default the lord then
carries on without it - which leaves a node that looks up from outside while part of it is dead.
With `on_give_up = "exit"` the lord instead drains the node and `aether up` exits with **status 3**,
so the supervisor above it (systemd `Restart=always`, a container restart policy) starts the whole
node afresh. Set it on every node whose lord is supervised; leave the default for a node nothing
restarts. A permanent cause then shows as a crash loop of the node, paced by the supervisor's own
back-off and visible in its record. It covers manifest thralls, not dynamic children. A restart whose
process cannot even be started (the program is gone, say) counts as one more crash; for a
`scope = "singleton"` thrall those failed starts are the only thing that counts - its crashes are
retried without a limit. Details: [DESIGN.md §9](./DESIGN.md).

By default every thrall self-terminates when it can no longer verify its lord's lease, so no
thrall outlives its lord. On a shared external bus a KV hiccup then reaps the whole tree. Set
`fencing = false` on a thrall whose orphan is harmless (a stateless / read-only poller) so a bus
blip does not take it down - it then **may** outlive its lord, so use it only for thralls that own
nothing. Singleton fencing (one instance within the app) is separate and stays on.

A stop of the whole machine (a suspended laptop, a paused VM) is no such loss: a thrall gives its lord
up only when two reads in a row do not find the lease, so the lord has time to renew it on wake-up. A singleton, the
built-in HTTP edge included, may still be restarted after a stop longer than the lock TTL (3 s), because
its lock has expired in the meantime.

**One lord per app** is enforced: a second lord starting for an app another lord is already
running refuses to start (rather than stomp its lease and crash-loop the tree). Run one lord per
app; for many isolated sites, give each its own node and app (leaf-node isolation), not two lords
racing on one bus.

### Starting a thrall without a shell

`cmd` is a shell command line: the lord runs it as `sh -c '<cmd>'`, so it may use `$VARIABLES`,
quoting and the rest of shell syntax. `exec` is the thrall's argv instead - the program and its
arguments, started directly with no shell, so they reach the program exactly as written (spaces,
quotes and `$` included) and a host with no `sh` at all can run it. A thrall has one or the other;
the manifest load rejects both, neither, and a program it cannot find (an absolute path, a path
relative to where the lord runs, or a name on its `PATH`). A child started at runtime takes `exec`
too (`SpawnSpec.Exec` in Go, `exec` in TS and Python); a missing program refuses the spawn. Behind a
`launcher` (below) both checks are the launcher's, see there.

`launcher` puts a program of the deployment in front of every process the lord starts - manifest
thralls, children started at runtime and built-in edge servers alike. The lord runs
`launcher... <argv of the thrall>` (`sh -c '<cmd>'` for a `cmd` thrall), and the launcher learns
which thrall it is starting from `AETHER_NAME` and `AETHER_APP`, so it can, say, pick a sandbox
profile for that thrall, confine itself and then `exec` the thrall:

```toml
launcher = ["/usr/local/bin/sandbox", "--profiles", "/etc/sandbox", "--"]

[[thrall]]
name = "memory"
exec = ["/usr/local/bin/thrall-memory", "--data", "/var/lib/memory"]
```

The launcher is a policy of the deployment, not of a thrall: a thrall cannot opt out of it and a
spawn request cannot name another, so a thrall cannot leave its confinement by starting a child. That
holds only if the launcher **ends its own option parsing** where its arguments end (the closing `--`
above): what follows is the thrall's argv, and a thrall chooses the `exec` of the children it starts.
The lord refuses an `exec` whose program starts with `-`; options further on are the launcher's to
leave alone.

**The name of a child started at runtime is chosen by the thrall that asks for it** (the lord refuses
only the names the manifest uses), so it proves nothing. The lord marks such a child with
`AETHER_DYNAMIC=1` in its environment, which manifest thralls and edge servers never carry. A launcher
that picks a profile by `AETHER_NAME` must use a separate, stricter set of profiles when it sees the
mark, or a confined thrall could start a child under the name of a better profile.

The launcher also **finds the thrall's program**: the lord looks up only the launcher's own and hands
`exec` on as written, since the launcher may resolve it in another root, mount namespace or `PATH`.
Give absolute paths. A program missing there is refused neither by the manifest load nor by a spawn
request; the launcher fails to run it, and the thrall goes through the ordinary restarts to a give-up.

It should `exec` the thrall, so the PID the lord supervises, signals and measures is the thrall's own.
One that keeps running as the thrall's parent, waits for it and exits with its status works too, only
the PID shown is then the launcher's - **provided the thrall stays in the launcher's process group and
session**. Stopping acts on the whole group and RSS/CPU are summed over it, so a launcher must not
move the thrall out (`setsid`, `bwrap --new-session`): the lord could then neither stop nor measure it.

A missing launcher program fails the manifest load. Without `exec` and `launcher` nothing changes: `cmd`
manifests run as they always did. Details: [DESIGN.md §9](./DESIGN.md).

Unlike `cmd`, `exec` and `launcher` do not run a script that has no `#!` line: a shell runs such a file
itself, the operating system refuses to (`exec format error`). The load finds the file and accepts
it, so this shows when the thrall starts - `aether up` then stops whatever it had already started
and exits with status 1.

Runnable demo: `examples/counter/aether-exec.toml` with `launcher.sh`.

**Compatibility.** Upgrade the lord before a manifest uses these keys. An older lord skips `launcher`
and `exec` silently: the thralls **run without the launcher**, and a thrall that has only `exec` exits at
once and is given up on. It refuses a spawn request with `exec` as `name and cmd are required`. This
lord and later ones log a warning that names the manifest keys they do not know (a typo shows the same
way) and start anyway. Details: [DESIGN.md §7](./DESIGN.md).

## HTTP edge (ingress)

An **edge** is a process whose input arrives from *outside* the ether (a push - HTTP) rather than
from a mailbox (a pull). A `[[edge.http]]` section maps HTTP routes to a thrall operation with **no
code** - the lord runs a built-in `aether _edge` server for it, supervised as a singleton thrall
(heartbeat, restart, drain, fencing):

```toml
[[edge.http]]
name = "api"
addr = ":8080"
route."GET /value"      = { thrall = "counter", op = "get", kind = "call" }   # waits for the reply -> body
route."POST /increment" = { thrall = "counter", op = "inc", kind = "cast" }   # fire-and-forget -> 202

[[edge.http]]                            # multiple servers, each on its own port, in one manifest
name = "admin"
addr = ":8081"
route."POST /decrement" = { thrall = "counter", op = "dec", kind = "cast" }
```

A `call` route returns the thrall's reply as the body (200); a `cast` route returns 202. Errors map
deterministically: application error -> 502 (a refusal included), no responders -> 503, a full
mailbox (`overloaded`) -> 503, reply timeout -> 504 (also when the thrall dropped the call past its
deadline), unknown route -> 404. Every 503 carries `Retry-After: 1`. Each route's `thrall` is checked at manifest load against the declared thralls, so a
typo (`thrall = "countr"`) fails `aether up` loudly instead of surfacing as a runtime timeout. A real
port is held by one active instance (singleton); aether does no load balancing - put a reverse proxy
in front to scale a single port. Runnable demo: `examples/webserver/`.

**Custom edge (you write the code).** When a route cannot be expressed as configuration - custom auth,
transformation, a non-HTTP protocol (a SCADA driver, cron, tail) - write the edge yourself via
`StartEdge` / `startEdge` / `start_edge` (**Go, TS and Python SDK**): you supply a run-loop that owns the
socket and a graceful-stop hook, and get heartbeat/restart/drain/fencing for free. A custom edge is an
ordinary `[[thrall]]` with a `cmd`, so it coexists with the built-in ingress in one manifest - and a TS or
Python edge is indistinguishable from a Go edge under the same lord. Demos: `examples/webserver-custom/`
(`main.go`, `edge.ts`, `edge.py`). `SSEStream` (live push) has the same full Go+TS+Python parity - edge is
polyglot across all three SDKs. Design: [DESIGN.md §12b](./DESIGN.md).

```go
thrall.StartEdge(thrall.EdgeDef{
    Init: func(ctx *thrall.Ctx) error { /* build the http.Server */ return nil },
    Run: func(ctx *thrall.Ctx, stop <-chan struct{}) error {
        if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
            return err // a real error -> abnormal exit -> the lord restarts; ErrServerClosed is a clean drain
        }
        return nil
    },
    Stop: func() { srv.Shutdown(context.Background()) }, // graceful hook on drain
})
```

**Live push to the browser (SSE).** The reverse flow - ether -> browser. `thrall.SSEStream` lets an edge
push events out over Server-Sent Events, scoped per client: your handler authorizes the request and
passes the authorized subject scope to `ServeClient`, which gives that connection its own NATS
subscription - so NATS never delivers a client an out-of-scope event. Backpressure drops for a slow
client; `Close` drains live connections. Read-only (control goes through ingress); reconnect is the
browser's `EventSource` retry with no server-side replay. Demo: `examples/live-dashboard/` (two clients,
each streaming only its own site).

```go
stream := thrall.NewSSEStream(ctx)
mux.HandleFunc("/events", func(w http.ResponseWriter, r *http.Request) {
    scope := authorize(r)                 // your code: verify a token -> subject scope
    if scope == nil { http.Error(w, "unauthorized", 401); return }
    stream.ServeClient(w, r, scope...)    // holds the SSE connection, forwards only that scope
})
// on drain: stream.Close(); srv.Shutdown(ctx)
```

## HTTP ingress for web thralls

The built-in edge above keeps HTTP *at the edge*: a route maps to a thrall operation and the thrall
never sees HTTP. A **web thrall** is the inverse - a thrall that *is* the web server. It answers one
operation, `http_request`, with an `http_response`, does its own path routing and **owns no port**
(`thrall.StartWeb` / `startWeb` / `start_web`). What puts it on the network is `http-ingress`
(`cmd/http-ingress`): it owns the HTTP socket, maps the request's `Host` to a web thrall, forwards
the whole request as **one call** over the bus and writes the reply back. Adding a site is a route,
not a new server.

```bash
go build -o bin/http-ingress ./cmd/http-ingress
```
```toml
[[thrall]]
name  = "ingress"
cmd   = "./bin/http-ingress -addr 127.0.0.1:7391 -routes routes.json"   # or -registry
scope = "singleton"          # it binds a port: one active instance
```

**One request at a time, or many.** A web thrall is written in one of two shapes. `Handle` threads
a state from one request to the next and is serialized by the mailbox like every thrall. `Serve`
has no next state and runs up to `Concurrency` requests at once (default 32), so a slow request
does not hold up the others - the right shape for a gateway:

```go
thrall.StartWeb(thrall.WebDef[*site]{
    Init:  func(ctx *thrall.Ctx) (*site, error) { return newSite(ctx), nil }, // built once, shared
    Serve: func(req thrall.HTTPRequest, s *site, ctx *thrall.Ctx) (thrall.HTTPResponse, error) {
        return s.route(req, ctx), nil // runs concurrently: s is read-only or guards itself
    },
    Concurrency: 16, // optional; 0 = 32, 1 = serialized
})
```

A failing handler costs one request, in either shape: a returned error, a thrown exception or a
panic is answered with a bare 500 by the web thrall itself, logged with the request's trace, and
the thrall keeps serving. A Go panic and a TS or Python exception are logged with the stack and
counted (`aether_panics_total`); an error a Go handler *returns* is logged and becomes the thrall's
last error, without a stack and without the count.

The shared value is never replaced by the runtime; what must change one request at a time belongs
in an ordinary thrall the handler calls. Requests beyond the limit wait and are dropped when their
caller's deadline passes. TS (`serve`, `concurrency`) and Python (`serve=`, `concurrency=`) are the
same. Details and the rules for shared state: [DESIGN.md §12b](./DESIGN.md).

The ingress is an ordinary edge thrall (`thrall.StartEdge`), so the lord supervises it like any other. Run it
**behind a reverse proxy** that terminates TLS (Caddy, nginx) and bind it to loopback. Demo:
`examples/http-ingress/`.

**Routing** is default-deny: only a host a route provider admits reaches the ether.

- `-routes routes.json` - a static `{host: thrall}` file.
- `-registry` - each host is resolved against a `site-registry` thrall over the bus, so sites are
  published and retired at runtime. Answers are cached for `-registry-ttl`. If the registry cannot
  be reached, the last known answer of a host keeps being served for `-registry-stale` past its TTL,
  and a host with no such answer gets **503, not 404** - "we cannot look it up" must not read as
  "the site does not exist".

**One request is one bus message**, in both directions, so sizes are bounded by the bus
(`max_payload`, 1 MiB by default) rather than by an arbitrary number:

- the request body limit is derived from the connection's max payload, leaving room for the headers,
  the envelope and base64: about **714 KiB** on a default bus. A larger body is answered **413**
  before anything is forwarded - never truncated;
- a response that does not fit is a **502** whose log line names the cause. (Streaming and replies
  split over several messages are not supported.)

**What the client is told**, when the ingress answers itself:

| Status | When |
|---|---|
| 404 | no route for the host (default-deny) |
| 408 | the request body did not arrive within `-read-timeout` |
| 413 | the body is over the limit, or the request does not fit one bus message |
| 431 | the request line and headers are over `-max-header-bytes` |
| 500 | (from the web thrall, not the ingress) its handler failed - returned an error, threw or panicked; the thrall logged it under the request's trace and keeps serving |
| 502 | the thrall answered with an error reply (a refusal, an escalation), with no usable status, or with a response too large for the bus |
| 503 | the thrall is not running, its mailbox is full (it answered `overloaded`), or the route table cannot be reached (with `Retry-After`) |
| 504 | no reply within `-timeout` - also when the thrall dropped the call past its deadline |

Everything else is the web thrall's own response, forwarded as is. A web thrall answers its own
"no" as an HTTP response, so the ingress does not map refusal codes to statuses.

**Every call carries a deadline and a trace.** The call goes through the SDK client, so it states
when the ingress stops waiting (`-timeout`): a thrall that only gets to the request later drops it
instead of doing work nobody is waiting for. The trace is minted per request, is the handler's
`ctx.Trace` (its own calls continue it), appears in every log line of the request and is returned to
the browser in the **`X-Aether-Trace`** response header.

**Request facts a client cannot fake.** The `http_request` payload carries `host` (the Host the
request was addressed to), `scheme` (`http` / `https`) and `client_ip`. The ingress derives them from
its own connection and consults `X-Forwarded-For` / `X-Forwarded-Proto` **only when its peer is a
trusted proxy** (`-trusted-proxies`, default loopback - where the reverse proxy runs when both share
a host; list the proxy's address when it reaches the ingress from elsewhere, e.g. a container
bridge). The client is the nearest address in the chain that is not a trusted proxy. Forwarding
headers a client sent never reach the thrall: `X-Forwarded-*`, `Forwarded` and `X-Real-IP` are
dropped and `X-Forwarded-For` / `-Proto` / `-Host` rewritten from the established facts. An ingress
that predates the fields leaves them empty; treat an empty `client_ip` as "not stated", never as
trusted.

**Limits** - every one has a safe default and can be tuned, none can be switched off:

| Flag | Default | Bounds |
|---|---|---|
| `-timeout` | `5s` | waiting for the web thrall's reply (then 504); also the call's deadline |
| `-read-header-timeout` | `5s` | the client sending the request line and headers |
| `-read-timeout` | `30s` | the client sending the whole request, body included (then 408) |
| `-write-timeout` | `30s` | the client reading the response, counted from when the ingress has it |
| `-idle-timeout` | `2m` | a keep-alive connection between requests |
| `-max-conns` | `256` | connections served at once; further ones wait to be accepted |
| `-max-header-bytes` | `65536` | request line plus headers (then 431) |
| `-max-body-bytes` | `0` | request body (then 413); `0` = what one bus message carries, a higher value is lowered to that |
| `-trusted-proxies` | `127.0.0.0/8,::1/128` | whose forwarding headers are believed; empty = nobody's |
| `-registry-ttl` | `5s` | how long a resolved route is used before the registry is asked again |
| `-registry-stale` | `5m` | how long past its TTL a route is served while the registry is unreachable; `0` = not at all |
| `-registry-cache-size` | `4096` | cached routable hosts and, separately, cached denied hosts |

Also: `-addr` (default `:7391`), `-routes`, `-registry`, `-registry-subject`
(default `aether.ae.site-registry.call`), `-registry-scope` (`public` | `vpn`).

**Log.** One `http access` line per request - method, host, path, status, duration, trace, client
address, thrall, body sizes - and **no query string, headers or bodies**, which is where tokens and
cookies travel. Every response the ingress produces itself is preceded by an `ingress request
failed` line with the same trace, a stable `cause` (`no_route`, `routes_unavailable`,
`body_too_large`, `request_too_large`, `body_timeout`, `thrall_unavailable`, `thrall_overloaded`,
`thrall_timeout`, `thrall_error`, `response_too_large`, `invalid_reply`) and the underlying error.

`go build ./examples/http-ingress` still yields the same binary (a wrapper over the same program),
for tooling that has not moved to `./cmd/http-ingress` yet. Design: [DESIGN.md §12b](./DESIGN.md).

## Overload (bounded mailbox)

A thrall that cannot keep up does not crash, so supervision does not help it; what it does with the
messages it cannot take is the mailbox's job, and it behaves the same in Go, TS and Python.

- **The mailbox is bounded** by a count and by bytes: `mailbox_max` (default **10,000** messages)
  and `mailbox_max_bytes` (default **64 MiB**), per `[[thrall]]` or through `AETHER_MAILBOX_MAX` /
  `AETHER_MAILBOX_MAX_BYTES` (set on the lord, they are the node's default). An empty mailbox admits
  any message, so a large one is never shut out.
- **A call to a full mailbox is refused at once** with the `overloaded` error (`retryable: true`):
  nothing was queued or ran, so a retry is safe. Tell it apart with `thrall.IsOverloaded(err)` /
  `isOverloaded(err)` / `is_overloaded(err)` (or `err.Overloaded()` / `err.overloaded`). The HTTP
  ingress and the built-in edge turn it into **503 with `Retry-After`**.
- **A cast to a full mailbox is dropped and counted** - never dropped without a count.
- **One warning per episode** (`mailbox full (...): refusing calls and dropping casts`) and one info
  line once both the depth and the bytes are back to half their limits (`mailbox recovered: refused
  N calls and dropped M casts while full`), so a flood does not flood the log.
- **A durable cast is never dropped for the bound.** The durable consumer fetches only as many casts
  as the mailbox has room for, by count and by bytes (sized from the largest cast of its previous
  batch, so only the first batch or one of larger casts can overshoot the byte limit, by at most a
  batch), so under load they wait in the stream. A long handler is reported to
  the server as in progress every `AckWait/3`, so neither it nor the casts behind it are redelivered
  while the process lives. A cast whose handler keeps crashing the thrall (a panic, an OOM kill) is
  given up as **poison** after `max_deliver` handler starts (default 5, `AETHER_MAX_DELIVER`):
  terminated, logged and counted, its starts tracked in the KV bucket `aether_deliveries`.

`aether ps` shows the depth against the limit and flags a thrall that turned messages away (a `-`
in `DEPTH` is a thrall whose SDK predates the bound):

```
NAME           PID      STATUS     DEPTH        VERSION    AGE
counter        4321     ready      3/10000      1.2.0      2s
flooder        4400     ready      100/100      1.2.0      1s  ! overloaded (refused 7, dropped 12, nats 3)
ledger         4500     ready      0/10000      2.0.0      1s  ! overloaded (refused 0, dropped 5)  ! poison 1
```

`nats` counts messages the NATS client library itself discarded before the mailbox saw them, which
it seldom does: the mailbox fills first. `aether describe` adds `mailbox`, `overload`, `durable`
(backlog, unacked, redelivered) and `poison` lines (`- (no limit reported)` for a thrall whose SDK
predates the bound), `aether fleet` the same overload and poison markers per thrall, the dashboard a
`depth/max` tile and warning tiles for non-zero counters (refused, dropped, nats dropped, poison,
redelivered), and `/metrics` the series in [Observability](#observability).

The bound covers the runtime only. Bus quotas (`max_payload`, `max_pending`, connections, JetStream
storage) belong to the NATS account and memory and CPU to the OS (cgroups); [DESIGN.md §13d](./DESIGN.md)
draws that boundary, recommends a configuration for a bus shared by tenants, and lists the known
deviations between the SDKs. A flooded thrall keeps its overload to itself: its neighbour on the
same node answered every call in the noisy-neighbour test, and `scripts/overload-perf.sh` measures
the neighbour's p99 under the flood (target under 50 ms; measured 2.42 ms against 1.04 ms calm, see
[examples/overload-perf/REPORT.md](./examples/overload-perf/REPORT.md)).

**Compatibility.** Every new wire field is optional. An older thrall under a new lord reports no
limit (a dash in `ps` and `describe`); a new thrall under an older lord runs with the SDK
defaults; an older caller sees `overloaded` as an ordinary error reply. Details:
[DESIGN.md §7](./DESIGN.md).

## Durability

`durable = true` means a cast is **not lost** if the thrall crashes before handling it - it does
**not** mean the thrall's state is remembered (a restart runs a clean `init`, like OTP). How long the
durable mailbox survives depends on where JetStream stores it:

| Mode | Config | Survives a thrall crash | Survives a lord/process restart |
|---|---|---|---|
| embedded, ephemeral (default) | `mode="embedded"` | ✅ | ❌ (temp dir wiped on Stop) |
| embedded, persistent | `mode="embedded"` + `store_dir` | ✅ | ✅ (same host, same dir) |
| external, persistent | `mode="external"` | ✅ | ✅ (independent of the app host) |

Use `store_dir` for a single-host deployment that must keep the mailbox across restarts (see
`examples/counter/aether-durable-persistent.toml`); use external NATS when durability must be
independent of the application host. Full model: [DESIGN.md §13](./DESIGN.md).

The lord creates the mailbox stream without size or age limits on purpose: a limit could only
discard stored casts or refuse new ones. Bound the total with the NATS account's JetStream limits
instead ([DESIGN.md §13d](./DESIGN.md)).

How a slow handler and a cast that keeps crashing the thrall are handled:
[Overload](#overload-bounded-mailbox).

### Upgrading from an embedded NATS 2.10

aether embeds nats-server 2.15 and nats.go 1.55. Up to v0.10 it was 2.10 and 1.37. For a project built
on aether that means:

- **Go 1.27** to build it; nats-server asks for it. TypeScript and Python thralls need nothing.
- **A `store_dir` is taken over as it is**: casts waiting in a mailbox, event logs and KV buckets. Going
  back to the older aether works on the same directory too, though only a copy made beforehand is sure
  to: NATS does not promise that an older server reads what a newer one wrote.
- **Only the owner may read the files in `store_dir`** that the new server writes. The old one let the
  group read them too, so a backup that runs as another user of that group needs a new arrangement.
- **In Go, errors of a refused publish or subscription read differently.** Match them with
  `errors.Is(err, nats.ErrPermissionViolation)`, not by their text.
- **In Go, publishing to a subject with a space in it returns `nats: invalid subject`**, and so does
  `ctx.NATS.PublishRequest` with an empty reply. Use `Publish` for a message without one.
- **A request may not name a subject under `$JS.` as its reply.** The server refuses the publish.
- **JetStream refuses a request with a field it does not know**, where it used to ignore the field. This
  concerns requests written by hand, not those of the client libraries.
- **A stream takes at most 1000 consumers**, unless its `max_consumers` says otherwise.
- **An external NATS from 2.11 on drops plain casts in a burst.** It lets only so many messages wait to be
  stored in a stream (100,000 or 128 MB in 2.15, 10,000 messages in 2.11) and drops the rest with nothing
  but a warning in its log. Raise `max_buffered_msgs` and `max_buffered_size` in its `jetstream` block, or
  send what must not be lost as a [confirmed cast](#confirmed-cast), which returns an error. In the
  embedded server aether has lifted the limit.
- **An external NATS may stay on 2.10.** It then lacks the fixes of the newer versions, see the limits
  in [Security](#security).

### A stream the lord refuses

If a stream with the name of the mailbox or of the [event log](#event-sourced-rebuild) is already
there, the lord takes it over only when it treats messages the same way as one of its own. One on another
subject, with another retention policy, or one that republishes messages would lose them or show them to
somebody else, so the lord does not start and the error says what is wrong. Replicas, placement,
compression and the limits of a mailbox are yours to set ([DESIGN.md §13](./DESIGN.md)).

The lord never changes or deletes such a stream. To correct it and keep its messages, back it up, change
its configuration and restore it. That works for every option, also for those the server does not let you
change on a stream in place (a work queue, a sealed stream, `allow_msg_ttl`). With the app stopped and the
[`nats` CLI](https://github.com/nats-io/natscli):

```bash
nats backup stream aether_myapp_acct_evt ./backup
nats stream info aether_myapp_acct_evt --json | jq .config > config.json
# edit config.json: remove or correct what the error named
nats stream rm aether_myapp_acct_evt
nats backup restore stream ./backup --config config.json
```

- On an external NATS do it with the lord identity; the operator role may not.
- **The embedded server stops with the app**, so run a server of your own over its directory for the
  time being: `nats-server -js -sd <store_dir> -a 127.0.0.1 -p <free port>`, and pass
  `--server nats://127.0.0.1:<port>` to `nats`. Use the version aether embeds (2.15), so that the files
  stay readable to it. With `[nats.leaf]` the streams belong to the account of the site, so that server
  needs a configuration with the same account.
- If the messages do not matter, deleting the stream is enough: the lord creates a new one.

### Confirmed cast

The mailbox protects a cast only once the stream has stored it: a plain `cast` is fire-and-forget,
so one sent while the bus is unreachable is lost without the sender knowing. When losing data is
not acceptable (sensor readings, payments), send a **confirmed cast** to the durable thrall. It
returns only after the target's mailbox stored the message; an error means it may not be stored,
and you retry with the same idempotency key (deduplicated within the mailbox's 2-minute window).
A target that is not durable fails with `ErrNotDurable` / `NotDurableError` and nothing is sent.

```go
err := thrall.CastConfirmed("sink", "sample", s, 5*time.Second, thrall.WithIdempotencyKey(s.ID))
```

```ts
await ctx.castConfirmed("sink", "sample", s, { idempotencyKey: s.id });
```

```python
await ctx.cast_confirmed("sink", "sample", s, idempotency_key=s["id"])
```

Delivery from the mailbox to the handler stays at-least-once, so handlers must be idempotent.
Details: [DESIGN.md §13](./DESIGN.md).

## Event-sourced rebuild

The durable mailbox keeps *messages*, not *state* - a restarted thrall runs a clean `init`. To
make **state** survive a restart, opt a thrall into an **event log** and rebuild from it: "the
log is truth, state is a projection". The event log is a separate **retention** stream (kept, so
it can be replayed), independent of the WorkQueue mailbox; the lord provisions it when the
manifest sets `event_log = true`.

```toml
[[thrall]]
name = "account"
cmd  = "../../bin/account"
event_log = true
event_log_use = "rebuild"       # or "audit"; declares what the log is for - see the caveat below
# event_log_max_msgs = 100000   # optional retention bounds - rejected with "rebuild"
# event_log_max_age_ms = 604800000
```

> **Retention vs rebuild.** `Rebuild` folds the *whole* log, and there is no snapshot or
> compaction (yet). So a retention bound silently truncates the rebuilt state once it purges old
> events - safe for an audit-only log, wrong as a rebuild source. Declare the intent with
> `event_log_use`: `"rebuild"` + a bound is a **config error** (`aether up` fails, telling you to
> drop the bound or switch to `"audit"`); `"audit"` + a bound is fine and silent; leaving it unset
> keeps the old behaviour - a bound just logs a startup warning. Leave the log unbounded if you
> rebuild from it. The same holds for a limit by size or per subject set on the stream itself, which
> the manifest cannot express; `max_msgs` and `max_age` on the stream have to match the manifest.

A thrall `Append`s domain events as it handles messages, and `Rebuild`s its state from the log
in `init` (works for both the GenServer and the FSM behaviour, since both have an `init`):

```go
Init: func(ctx *thrall.Ctx) (account, error) {
  // replay the log into the balance; empty log -> the initial value
  return thrall.Rebuild(ctx, account{}, apply)
},
HandleCast: map[string]thrall.CastFn[account]{
  "deposit": func(payload json.RawMessage, acc account, ctx *thrall.Ctx) (account, error) {
    ctx.Append(delta{Delta: amount}) // persist first (the log is the truth)
    acc.Balance += amount
    return acc, nil
  },
},
```

Replay is ordered, and complete as long as retention keeps the whole log (single-writer = append
order). Because the mailbox is at-least-once, **the fold must be idempotent** (an event may be
replayed). A *non-idempotent* event (a signed delta, not "set to X") needs more: pass a dedup key
to `Append` - typically `ctx.MsgID`, the id of the message being handled - so a redelivered
command does not write the event twice (within the stream's duplicate window). See the
**command-key pattern** in [DESIGN §13c](./DESIGN.md). If the thrall keeps state derived from the
stored bytes (a hash chain over its log), add the reject-duplicate option (`RejectDuplicate()` /
`{ rejectDuplicate: true }` / `reject_duplicate=True` in Go / TS / Python) and a duplicate becomes
an error (`ErrDuplicate` / `DuplicateAppendError` / `DuplicateAppend`) instead of a silent success.
`Rebuild` is complete or it fails: deleted messages are skipped, even a deleted tail or a log
purged while it replays, but a replay that stalls before the end, or that lost events on the way
because its connection broke, fails with
`ErrReplayIncomplete` / `ReplayIncompleteError` / `ReplayIncomplete` rather than returning
partial state. With a persistent JetStream (`store_dir` or
external), the rebuilt state survives stopping and starting `aether up`. Mirrored in all three
SDKs (`ctx.append` + `rebuild` in TS/Python). Snapshots and compaction are future work. Runnable
demo: `examples/eventsourced/` (a bank account whose balance survives a restart).

The command-key dedups the *event-log write*; the handler still runs on every delivery. To
deduplicate the **processing** too, mark the thrall `Idempotent` (`idempotent` / `idempotent=True`):
a call/cast is deduplicated by an idempotency key - a stable key the caller supplies
(`WithIdempotencyKey` / `opts.idempotencyKey` / `idempotency_key=`), else the envelope id - so a
duplicate cast is skipped and a duplicate call returns the first reply from a cache. It is opt-in,
bounded, and **in-memory** (it holds for the thrall's lifetime, not across a restart), which makes it
complementary to the command-key: handler dedup stops double-processing while the thrall is alive,
the event log keeps the write single even across a restart. All three SDKs; see [DESIGN §13c](./DESIGN.md).

## Singleton fencing (liveness, not write-exclusivity)

A `scope="singleton"` thrall holds a KV-CAS lock, and if it loses that lock (a new holder took it,
or it cannot reach the KV past the lease) it **self-terminates**. That bounds the window in which
two instances are *alive* to the lock TTL - which is what the soak suite measures, and what
lord/orphan failover needs.

It is **not** a strict single-writer guarantee. A lease plus self-termination can never be, per
[Kleppmann's fencing argument](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html):
between a lease expiring (a new holder starting) and the old, e.g. GC-paused, instance *noticing*
and exiting, the old instance can still issue a write. The guarantee is "**at most one live
instance, overlap ≤ lock TTL**", not "exactly one writer".

If you need strict single-writer against a resource (a PLC, a driver, a DB), enforce a **fencing
token** at that resource: the lord stamps a monotonic epoch into the lock, and a handler reads it
as `ctx.SingletonEpoch` (`ctx.singletonEpoch` / `ctx.singleton_epoch`, 0 for a non-singleton).
Send it with every write and have the resource reject a lower epoch, so a stale writer is fenced
out even if it has not yet self-terminated. Runnable demo in all three languages:
[`examples/fencing-token/`](./examples/fencing-token/).

## Multi-node and isolation

![Hub and spoke fleet: a hub connects three leaf sites, each a single binary bound to its own NATS account so the sites cannot see each other, while the hub still aggregates a fleet-wide health view](docs/diagrams/aether-fleet.svg)

One lord runs one app on one NATS node - that boundary is deliberate ([one lord per
app](#manifest-example) is enforced at startup). To run
across many machines or sites, you do **not** point many lords at one bus; you give each node its
own lord, its own app, and its own NATS **leaf node with its own account**. A central hub connects
the leaves and imports only the **data plane** (`aether.<app>.<name>.*`); each site's supervision
and KV fencing (`aether._lord.*`) stay **node-local** and invisible to the others. So sites that
must not see each other simply do not - isolation is a property of the NATS topology, not something
the lord enforces per message.

This keeps the model coherent: the lord stays a single-node supervisor, cross-node reach is a
NATS-layer concern, and a "global" single instance is the one node that owns that responsibility -
not a lock several lords contend for (which does not work; see the fencing section). Full design:
[DESIGN.md §11b](./DESIGN.md). Runnable spike: [`examples/hub-spoke-spike/`](./examples/hub-spoke-spike/)
(a hub + two isolated sites, asserting cross-node reach and negative isolation).

**Embedded spoke (`[nats.leaf]`).** For the common spoke - one node, one site, one hub link - a
site deploys as a single binary: `mode = "embedded"` plus a `[nats.leaf]` section makes the embedded
bus a leaf of the hub, bound into the site's account with its own JetStream domain, with no
hand-written spoke NATS config. Only the hub stays operator-authored (bring-your-own). Runnable demo:
[`examples/nats-leaf/`](./examples/nats-leaf/); asserted in `internal/ether/leaf_e2e_test.go`.

## Observability

The runtime reports on itself so a remote deployment can answer "why isn't it working" without
guessing. Three layers, all configured through the manifest and environment:

**Structured logs.** The lord and all three SDKs log as machine-parseable records with levels,
tagged with `component` / `app` / `name` so lord and thrall lines are tellable apart on a shared
stream. Configured by environment, and the lord injects the same config into every thrall so the
whole tree logs consistently:

```bash
AETHER_LOG_LEVEL=debug   # debug | info | warn | error  (default info)
AETHER_LOG_FORMAT=json   # json | text                  (default text, for dev)
```

**Metrics.** Enable the Prometheus endpoint in the manifest (off by default):

```toml
[observability]
metrics_addr = "127.0.0.1:7391"   # empty / omitted = disabled
dashboard    = true               # also serve the read-only observer dashboard at / (off by default)
```

Then scrape `http://127.0.0.1:7391/metrics`. The endpoint is the lord's own HTTP server, so it
works the same embedded or external. Exposed series:

| Metric | Type | Meaning |
|---|---|---|
| `aether_up` | gauge | 1 while the lord is running |
| `aether_thralls{status}` | gauge | thralls by current status (`starting`/`ready`/`down`/`stale`) |
| `aether_restarts_total{name}` | counter | restarts per thrall |
| `aether_gave_up_total{name}` | counter | thralls the lord stopped restarting (intensity exceeded). With `on_give_up = "exit"` the node exits right after, so alert on the supervisor's restart count there, not on this |
| `aether_heartbeat_misses_total{name}` | counter | detected heartbeat outages |
| `aether_mailbox_depth{name}` | gauge | messages a thrall has received and not finished: waiting and running, plus those the NATS client library holds for it (self-reported) |
| `aether_mailbox_max{name}` | gauge | the message limit of a thrall's mailbox (self-reported); no series for a thrall whose SDK predates the bound |
| `aether_in_flight{name}` | gauge | handlers a thrall is running right now (self-reported); `mailbox_depth - in_flight` is what waits. 0 or 1 for a serialized thrall, up to its concurrency for a concurrent web thrall |
| `aether_mailbox_latency_ms{name}` | gauge | most recent handler duration (self-reported) |
| `aether_processed_total{name}` | counter | messages a thrall has processed (self-reported) |
| `aether_panics_total{name}` | counter | handler crashes a **web** thrall contained (self-reported): each cost one request a 500, not the process. Any value above zero is a bug to find - the thrall's log has the trace and the stack |
| `aether_expired_total{name}` | counter | calls a thrall dropped unexecuted because their caller's deadline had passed (self-reported); a steady climb means callers time out behind a slow handler, or the node's clock is off |
| `aether_overloaded_total{name}` | counter | calls a thrall refused as `overloaded` because its mailbox was full (self-reported) |
| `aether_dropped_total{name}` | counter | casts a thrall dropped because its mailbox was full (self-reported) |
| `aether_nats_dropped_total{name}` | counter | messages the NATS client library discarded before the mailbox saw them (self-reported; Go and Python, the TS library discards nothing) |
| `aether_poison_total{name}` | counter | durable casts a thrall gave up as poison after `max_deliver` handler starts (self-reported) |
| `aether_durable_backlog{name}` | gauge | pending casts in a durable thrall's stream (JetStream `num_pending`) |
| `aether_durable_ack_pending{name}` | gauge | durable casts delivered and not yet acknowledged (consumer `num_ack_pending`) |
| `aether_durable_redelivered{name}` | gauge | of those, casts delivered more than once (consumer `num_redelivered`); one that stays up points at a cast that keeps crashing its thrall |
| `aether_thrall_rss_bytes{name}` | gauge | thrall resident memory, summed over its process group |
| `aether_thrall_cpu_percent{name}` | gauge | thrall CPU usage %, a delta over the sample interval, summed over its process group |

Thralls report their own mailbox metrics on the heartbeat they already send every 2s; the lord
aggregates them plus its own supervision counters. A thrall that stops heart-beating is marked
`stale` and counted (`aether_heartbeat_misses_total`) even though its process is still alive.

**Tuning liveness detection.** The heartbeat interval and how many misses count as `stale` are
configurable, so a latency-sensitive deployment can detect a hung thrall faster than the default
~6s. The lord injects the interval into the thralls and derives its own reaper threshold from the
same value, so the two never drift:

```toml
[liveness]
heartbeat_interval_ms = 500   # default 2000
stale_after_misses    = 2     # default 3   -> stale after 1s instead of 6s
```

(Process death is already detected instantly by the OS watcher; this tunes detection of the
hung-but-alive case. Faster connection-loss detection via NATS `$SYS` events is future work,
relevant to a networked topology where thralls connect over a network rather than to a local
embedded NATS.)

**Tracing.** The envelope carries a `trace` correlation id propagated across `call`/`cast` hops:
an edge (the CLI, or the first message) mints it, `ctx.Call` / `ctx.Cast` pass it downstream, and
it appears in the logs - so one logical operation can be followed across processes. See
`examples/tracing/` for a runnable two-thrall demo.

**Observer dashboard.** A read-only web view of the supervision tree, aether's analogue of
Erlang's `observer` / Phoenix LiveDashboard. Enable `dashboard = true` (it shares the `/metrics`
server, so it needs `metrics_addr`) and open `http://127.0.0.1:7391/`. It shows the live tree -
each thrall's status (`starting`/`ready`/`down`/`stale`), scope, restart policy, `durable`/
`event_log` flags and self-metrics (memory/CPU, mailbox depth against its limit, latency, processed, durable backlog and
unacked casts, restarts, plus warning tiles for refused, dropped, nats dropped, poison and redelivered messages once they are non-zero) -
and a live event feed pushed over SSE from the lifecycle stream, so the tree updates within ~1s of
a spawn/crash/restart without a page refresh. It is a consumer of signals the lord already holds
(no SDK change) and works the same embedded or external. It deliberately does **not** chart metrics
over time - that stays the domain of Prometheus/Grafana, which `/metrics` feeds - and it is
read-only (no control actions). The page is self-contained (no external assets), so it works
offline. Like `/metrics`, it binds wherever `metrics_addr` says (default a loopback address);
exposing it on a network needs authentication (a follow-up).

**Fleet health (across lords).** The observer dashboard is per-lord; for a view of **every lord on
the bus**, opt in with `fleet_health = true` and each lord publishes a curated summary of itself on
`aether._fleet.<app>.<lord_id>`. `aether fleet [--watch]` (a reusable aggregator) assembles the whole
fleet from those summaries - which lords are live or stale, their thralls, states and the verbs each
thrall declares (call/cast, the same op names in the same order that `aether describe` shows; a
thrall declaring none reads as a dash, and a long list is shortened with a `+N` tail while `describe`
keeps it complete) and the same alert markers as `aether ps` (rollout mismatch, `! overloaded
(...)`, `! poison N`, last error) - from one
place. It is deliberately a separate subject from supervision: `_fleet` is a curated summary meant to
be seen across lords, whereas the raw `aether._lord.>` channels are node-local. The payload is a JSON
contract, so an application dashboard can consume it in any language; a *domain* dashboard
(tags/alarms) is an application thrall that reads this feed as one input, not part of aether.

In a single account (one bus, or an external cluster's single account) the aggregator sees every
lord directly. **Across a leaf boundary** (a hub seeing its isolated spokes) the summary crosses as a
**stream export**: a `[nats.leaf]` spoke exports `aether._fleet.<app>.>` automatically, and the hub's
center account imports it - operator-authored, exactly like the data-plane import - so `aether fleet`
run against the hub shows every site. Supervision (`aether._lord.>`) is still never exported, so
isolation holds: only the curated summary crosses, and only where the hub imports it.

```
# hub NATS config (operator-authored): the center account imports each site's fleet health
HUB    { imports: [ { stream: { account: SITE_A, subject: "aether._fleet.sitea.>" } } ] }
SITE_A { exports: [ { stream: "aether._fleet.sitea.>" } ] }   # matches the spoke's own export
```

```toml
[observability]
fleet_health             = true    # publish this lord's health summary (off by default)
fleet_health_interval_ms = 5000    # publish cadence (default 5000)
```

**Self-description (what a thrall is, and what build runs).** Every thrall reports a
self-description on its heartbeat, so you can ask what it is without an ssh: the operations it
answers, its self-declared version, and the reason of its most recent failure. `aether describe
<name>` prints it; `aether ps` shows a version column, the mailbox depth and compact markers (rollout mismatch,
`! overloaded (...)`, `! poison N`, last error); `aether fleet` shows the version and the same markers per
thrall across the network.

```bash
aether describe counter
# name         counter
# status       ready
# version      1.4.0
# call ops     get, value
# cast ops     inc, reset
# mailbox      3/10000 messages
# overload     none
# metadata     site = A
# last error   handler_error: bad payload (2026-08-29 14:03:11)
```

Three choices make it honest and cheap:

- **Ops are derived, not declared.** The SDK reports the keys of a thrall's handler maps
  (`call_ops` / `cast_ops`), so a handler stays "just a map of functions" - you declare nothing.
  The two sets are kept apart so an `[[edge.http]]` route (itself a call or a cast) is validated
  against the right one: a route pointing at an op the thrall does not answer is logged as a warning
  once the thrall reports itself (the load-time check in [HTTP edge](#http-edge-ingress) only knows
  the target thrall exists, not its ops, because thralls start after the manifest loads).
- **Version lives with the code.** Declare it on the thrall (`version` on the Go `Def` / TS
  `ThrallDef` / Python `def_thrall`), so it answers "what actually runs here" - a manifest can go
  stale against the deployed binary exactly when you need the truth. `last_error` rides the same
  channel and resets on restart, like the processed counter; on an escalation the thrall sends a
  final "dying breath" heartbeat carrying the reason before it exits.
- **Metadata is the operator's, not the code's.** A `[[thrall]]` can carry `metadata = { site =
  "A", plc = "10.0.0.5" }` - a deployment fact. The lord attaches it from the manifest (it does not
  round-trip through the thrall) and shows it in `ps` / `describe` / `fleet`. By default it stays
  **out of the Prometheus labels**, where a high-cardinality value (a PLC address, an id) would
  explode the series count. To slice metrics by a *low-cardinality* key, opt in with an allowlist:
  `[observability] metadata_labels = ["site", "criticality"]` projects just those keys onto the
  per-thrall metrics (`aether_thrall_rss_bytes{name="...",site="A"}`), so you can group RSS by site
  or alarms by criticality in Grafana. Keep the list to keys with few values - never a PLC address.

A `[[thrall]]` can also declare `expected_version = "1.4.0"` - the build the operator says *should*
run there. The lord compares it against the version the thrall reports and raises a **rollout
mismatch** (a warning logged once, and a `! version mismatch` marker in `ps` / `describe` / `fleet`)
when they differ, so a stale binary shipped with the right manifest is caught instead of read off two
numbers by hand. The mismatch clears on its own once the versions line up.

## Quickstart

The default demo (`aether.toml`) is polyglot, so it needs Go, Bun and Python. Build the runtime
and the Go thrall, then set up the Bun and Python sides:

```bash
# 1) build the runtime and the Go counter thrall
go build -o bin/aether ./cmd/aether
go build -o bin/counter-go ./examples/counter

# 2) TypeScript workspace
bun install

# 3) Python thrall dependency
cd examples/counter
python -m venv .venv
.venv/bin/pip install -r requirements.txt
cd ../..

# 4) run it
cd examples/counter
../../bin/aether up -f aether.toml
# the gateway prints, once per second: counter=N counter-py=N counter-go=N
```

If `go` tries to download a different toolchain, prefix the build with `GOTOOLCHAIN=local`.

Sample manifests in `examples/counter/` (each runs with any of the three languages - the
thrall name comes from the manifest):

- `aether.toml` - the default polyglot demo (TS + Python + Go + gateway)
- `aether-durable.toml` - durable mailbox (embedded), survives a thrall restart
- `aether-durable-persistent.toml` - durable mailbox with a persistent embedded JetStream (`store_dir`)
- `aether-durable-poly.toml` - durable mailbox in both Python and Go
- `aether-external.toml` - against a standalone NATS cluster (7390)
- `aether-external-durable.toml` - durable mailbox on the external cluster (stream + KV off-runtime)
- `aether-observability.toml` - polyglot demo with the `/metrics` endpoint enabled
- `aether-singleton.toml` - singleton scope: one instance within the app, via a KV-CAS lock (external NATS)
- `aether-one-for-all.toml` - the one_for_all supervision strategy
- `aether-rest-for-one.toml` - the rest_for_one supervision strategy
- `aether-exec.toml` - a thrall started without a shell (`exec`) behind a small launcher script (`launcher.sh`)
- `aether-secure-external.toml` - external cluster over TLS with nkey auth
- `aether-docker.toml` - Go-only, embedded NATS; the manifest the Docker image runs by default
- `aether-docker-external.toml` - Go-only against an external NATS (the `docker-compose.yml` demo)

## Deployment (Docker)

aether runs in a container: the runtime is a single Go binary, and thralls are just `cmd`. The
repo ships a **Go image** (the runtime plus the Go counter thrall) and, below, a recipe for a
polyglot image.

```bash
# build and run the canonical Go image (runs aether-docker.toml on an embedded NATS)
docker build -t aether .
docker run --rm --name aether aether

# from another shell: drive the demo thrall
docker exec aether /app/bin/aether ps
docker exec aether /app/bin/aether call counter-go get     # -> 0
docker exec aether /app/bin/aether cast counter-go inc
docker exec aether /app/bin/aether call counter-go get     # -> 1

docker stop aether     # SIGTERM -> the lord drains, the container exits 0 within Docker's window
```

Things the image already handles, and the knobs you may want:

- **PID 1 reaping.** A thrall runs in its own process group, under `sh -c <cmd>` (or a launcher
  that does not exec it); the lord only waits on its direct children, so an orphaned grandchild
  reparents to PID 1. The image bakes
  [`tini`](https://github.com/krallin/tini) as the entrypoint to reap it. If you build your own
  image without tini, run it with `docker run --init`.
- **Graceful shutdown.** The lord handles SIGINT/SIGTERM, so `docker stop` triggers a drain and the
  container exits cleanly well inside Docker's default 10 s grace.
- **Persistence.** The embedded JetStream is in-container by default. To keep durable mailboxes /
  event logs across a container restart, set `store_dir` in the manifest and mount a volume there
  (e.g. `-v aether-data:/app/data` with `store_dir = "/app/data"`).
- **Metrics.** On Linux the per-thrall RSS/CPU (`/metrics`, `aether ps`, the dashboard) is read
  straight from `/proc`, so it needs no `ps` and works on a base image without `procps` too; `ps`
  is only the fallback when `/proc` cannot be read. The image keeps `procps` for debugging
  (`docker exec <container> ps`), not for the metrics. If no source works, the lord logs a warning
  once and skips the samples - supervision is not affected. A `cmd` thrall starts through `sh -c`,
  so its base image needs a shell; a thrall given as `exec` does not (see
  [Starting a thrall without a shell](#starting-a-thrall-without-a-shell)).

### Multi-node

A lord does not spawn processes into other containers, so distribution is **one lord per
container/node over a shared external NATS**, not many lords on one bus. `examples/counter/docker-compose.yml`
shows the shape - a `nats` service (JetStream on a named volume) plus an `aether` service pointed at
it:

```bash
cd examples/counter
docker compose up --build      # nats + one aether lord (counter-go) over nats://nats:4222
docker compose down            # keeps the js-data volume; add -v to wipe it
```

Scale by adding more `aether` services, **each with its own `app`** (its own slice of thralls).
Note: `docker compose up --scale aether=N` does **not** work - it would start N lords for the *same*
app, and one-lord-per-app (§14) makes all but the first refuse to start. That is correct behavior,
just not what `--scale` implies: give each replica a distinct `app` (and manifest) instead.

### Polyglot image (recipe)

Because thralls are `cmd`, a TS/Python deployment builds its own image on top of the same idea:
start from a base that carries the interpreters your thralls need (Go for the runtime, plus Bun
and/or a Python venv), install the SDK dependencies, and point the entrypoint at
`aether up -f <your-manifest>`. A ready-made polyglot Dockerfile is deliberately deferred until a
real deployment needs it (tracked in the backlog); the Go image above is the supported default.

## Security

By default the embedded server binds `127.0.0.1` and is meant for a trusted single host. To run
against a **networked / shared NATS**, connect over TLS with nkey authentication: add a `[nats.tls]`
CA and a `[nats.auth]` nkey seed to the manifest. The lord authenticates with them and injects the
**paths** (not the secrets) into every thrall, so all three SDKs connect the same secured way.

```toml
[nats]
mode = "external"
url  = "tls://nats.internal:4222"

[nats.tls]
ca = "/etc/aether/ca.pem"          # verify the server (server TLS)

[nats.auth]
nkey_seed = "/etc/aether/user.nk"  # authenticate (nkey)
```

Secrets are passed by **file path**, never as an env value - the nkey seed never appears in `ps` or
the process environment. A full example is `examples/counter/aether-secure-external.toml`.

**Securing the embedded server (`[nats.security]`).** To expose the *embedded* bus on the network
(instead of running against an external NATS), add a `[nats.security]` block: it binds the given
address with server-side TLS and requires nkey authentication. Absent, the server stays on
`127.0.0.1` with no auth, exactly as before - existing manifests are unaffected.

```toml
[nats]
mode = "embedded"

[nats.security]
listen    = "0.0.0.0:4222"                # network bind (absent = loopback, no auth)
tls_cert  = "/etc/aether/server.pem"      # server certificate + key (server-side TLS)
tls_key   = "/etc/aether/server-key.pem"
ca        = "/etc/aether/ca.pem"          # clients verify the server against it
nkey_seed = "/etc/aether/node.nk"         # the identity authorized to connect
```

The lord authenticates its own connection and injects the CA and seed into every thrall and the
operator endpoint, so the whole node speaks the same secured way. `nkey_seed` above is the **simple
tier**: one shared identity with full rights - encrypted and authenticated, but no role separation.

**Least-privilege tier (per-role identities).** For real least privilege, replace `nkey_seed` with
one seed per role - all three together, mutually exclusive with `nkey_seed`:

```toml
[nats.security]
listen        = "0.0.0.0:4222"
tls_cert      = "/etc/aether/server.pem"
tls_key       = "/etc/aether/server-key.pem"
ca            = "/etc/aether/ca.pem"
lord_nkey     = "/etc/aether/lord.nk"      # the supervisor: full rights
thrall_nkey   = "/etc/aether/thrall.nk"    # workers: data plane, but not supervision control
operator_nkey = "/etc/aether/operator.nk"  # CLI / dashboard: call/cast and observe, not control
```

The server then enforces a role-scoped permission set on each client's own publishes: a thrall
cannot command sibling thralls, forge lifecycle events, or write the fencing leases it only reads; an
operator cannot drive supervision, write the runtime KV buckets or event logs, or administer
JetStream. This is what keeps `aether._lord.>` node-local **by permission** on a networked bus, not
merely by non-export, within one limit the permissions cannot close (the reply subject of a request,
the last of the limits below): the tier guards against mistakes, not against someone deliberately
misusing the operator or thrall identity. The lord connects as the lord, injects the thrall identity
into thralls, and the operator endpoint carries the operator identity. A reference manifest is [`examples/counter/aether-secure-embedded.toml`](./examples/counter/aether-secure-embedded.toml).

The operator may not create, restore, delete, purge, reconfigure or snapshot a stream, delete one of
its messages, or create, update, fetch from, acknowledge on, pause, reset or delete a consumer: of
the JetStream API it only has what reads. Creation is on the list because JetStream acts through its
own internal client, which publish permissions do not reach: a stream of the operator's own could
RePublish into a runtime KV bucket or onto the lord's control subject, and a push consumer delivers
to the deliver subject named in its create request, so it could carry a message the operator stored
in an application's KV bucket onto the lord's control subject (a spawn the lord runs), into a
runtime KV bucket or onto the lifecycle events. A stream snapshot names its deliver subject in the
request body the same way. These denies close the paths whose destination travels in a stream's
configuration or in a request body; a destination given as the reply subject of a request stays open
outside JetStream's own subjects (the last limit below).

The registry, the fencing leases, the delivery ledger, the durable mailboxes and the event logs all
live in streams, and a stream name is a single subject token that cannot be matched by prefix, so
the ban covers every stream, the application's own included. JetStream administration belongs to the
lord identity (or whoever runs NATS); the operator still reads any KV key or stream message by
direct get, and stream info (`ps`, `describe`, KV `Get`). An operator script that creates, purges,
updates, deletes or snapshots streams, or creates a consumer, needs the lord identity. A refused
JetStream request gets no error reply: the server only reports the violation asynchronously, so the
client waits out its JetStream timeout.

On an **external** bus the policy is yours: deny your operator users the same subjects, including
`$JS.API.CONSUMER.CREATE.>` and `$JS.API.STREAM.SNAPSHOT.*` (without them, a push consumer or a
snapshot delivers onto a subject the user is denied) and `$JS.API.CONSUMER.PAUSE.*.*`,
`$JS.API.CONSUMER.RESET.*.*` and `$JS.API.CONSUMER.UNPIN.*.*`, which servers have had since 2.11 and
2.14 (without them, the user can stop or empty a durable mailbox). The whole list is in
[DESIGN.md §11b](./DESIGN.md); go through it again whenever you upgrade the server, as a new version
brings new requests. The reply-subject limit below holds there too, and on a server older than 2.14.10 (2.15.3
in the 2.15 line) the answers reach `$JS.>` as well: there any client that may send one request can
delete or purge any stream.

Four honest limits:

- The permissions are **deny-based** (allow all, subtract the dangerous subjects), chosen so
  JetStream and KV keep working - it is not a strict allow-list.
- A single shared thrall identity does **not** isolate one thrall from another (name-scoped channels
  stay open across thralls); the roles isolate the lord / thrall / operator boundaries, not
  thrall-vs-thrall. That is what [thrall identities](#thrall-identities) are for, which do not combine
  with `[nats.security]` yet.
- The operator has no KV `Keys()` or `Watch()`: nats.go runs both over a consumer, which the
  operator may not create. The `aether` CLI needs neither; an operator tool that does runs with the
  lord identity.
- **The reply subject of a request is checked only against JetStream's own subjects.** The server
  refuses a request whose answer would go to `$JS.>`, so nobody deletes or purges a stream that way.
  It does not hold any other reply subject against the client's permissions, and JetStream
  publishes every answer (an API response, a PubAck, the stored message a direct get returns) from
  its internal client onto that reply subject. So an operator, and a thrall, can still have
  server-generated content, or a message it stored in a bucket it may write, published onto a
  subject it is denied: an API response sent into the lord-liveness bucket overwrites the app's
  lease and every fenced thrall exits; a spawn envelope stored in an application's KV bucket and
  direct-got with the lord's control subject as the reply reaches the lord as a command it runs; a
  stored rollup direct-got into a runtime bucket wipes it; a cast into a durable mailbox whose reply
  is an event log appends to that log. Subject permissions cannot express a rule on reply subjects.
  The boundary that holds is a separate NATS account for the runtime state and the lord's control
  subjects. [Thrall identities](#thrall-identities) have it, the roles do not yet (see
  [ROADMAP.md](./ROADMAP.md)). Until then the role tier
  **guards against mistakes, not against someone deliberately misusing the operator or thrall
  identity**: give those identities only to clients you would trust not to turn against the node.

**Rotating credentials without downtime.** To renew a certificate or a key on a running node, replace
the file in place (the same path the manifest points at) and send the process **`SIGHUP`**; the
embedded server reloads the new credentials without a restart. A **TLS cert/key** rotation keeps live
connections up (they keep their negotiated session; new connections get the new cert - clients must
then trust the new CA). An **nkey** rotation applies the new authorization: the new key connects and
the old one is rejected; a connection still using the removed key is closed and reconnects with the
new key from its seed file - a brief drop. For that reason, rotating the **lord's own** key disrupts
the lord's system connection for that window, so a lord-key change is better done with a restart.
**Structural changes** (a different `listen`, adding or removing a role) are not a reload - they need
a node restart.

Scope: `[nats.tls]` / `[nats.auth]` secure the **client** side against an already-secured external
NATS (including the operator CLI, `--ca`/`--nkey`); `[nats.security]` secures the **embedded server**
itself for a networked bind, with either one shared identity or three least-privilege roles, and its
certificates and keys rotate without downtime (`SIGHUP`). Still open: mutual TLS - tracked in
[ROADMAP.md](./ROADMAP.md).

## Reliability testing (soak)

For high-reliability use (e.g. SCADA) the functional integration tests are not enough - they run for
seconds and cannot surface leaks, message loss under pressure or latency drift. The soak suite drives
the runtime under an hours-long load and checks it against concrete bars. It lives behind the `soak`
build tag, so normal CI (`go test ./...`) never runs it; you invoke it explicitly:

```bash
scripts/soak.sh smoke                 # ~2 min  - all scenarios, a quick end-to-end check
scripts/soak.sh default chaos         # ~45 min - one scenario (all|load|chaos|drain|singleton)
scripts/soak.sh overnight singleton   # ~8 h
scripts/soak.sh smoke 12345           # a fixed seed for a reproducible run

# ad-hoc: override the length, write the report to a file
AETHER_SOAK_DURATION=30s AETHER_SOAK_REPORT=soak.txt scripts/soak.sh smoke
```

Each timed scenario runs for the profile duration (so `all` at a long profile is long - pick a single
scenario for `default`/`overnight`). The suite measures:

- **Sustained load** - a concurrent `call` stream; bar: p99 < 50ms and no upward latency trend.
- **Durable no-loss** - a durable cast stream over JetStream; bar: every stored cast delivered
  (zero loss); duplicates are counted and tolerated.
- **Leak detection** - the lord's goroutines and heap plus a sample of thrall RSS; bar: < 10% growth
  after warm-up. (On a run too short to warm up, the deltas are reported but not enforced.)
- **Chaos** - random thralls are `SIGKILL`ed under load; bar: recovery per strategy < 3s, with durable
  delivery lossless through the kills (checked server-side by the stream draining to zero).
- **Orphan reaping** - a lord is `SIGKILL`ed, orphaning its thralls; bar: each orphan self-reaps
  within 10 s, on its own, once it can no longer verify the lord (fencing - a *liveness* bound, not
  write-exclusivity; see [Singleton fencing](#singleton-fencing-liveness-not-write-exclusivity)).
  (The former two-lords-race-a-singleton bar is retired: one lord per app is now enforced, and that
  topology never provided failover - the loser's instance mutually reaps.)
- **Graceful drain** - a durable thrall is drained mid-stream and restarted; bar: no work lost.

It ends with a structured report and a **non-zero exit on any bar breach**.

### Thrall identities

The tiers above protect the bus from outside and the runtime from its clients, but all thralls share
one identity (on the default loopback bus they have none), so any thrall can call any other and write
any name into `from`. When a thrall has to know who is calling, or must not be callable by everyone,
turn identities on. It is one switch for the whole app:

```toml
[identity]
enabled = true

[[thrall]]
name = "memory"
exec = ["./memory"]
event_log = true
event_log_use = "audit"              # required with event_log here: "audit" writes, "rebuild" also reads back

[[thrall]]
name  = "runner"
exec  = ["./runner"]
calls = ["memory:append", "registry"]  # one operation of memory, all of registry; "*" = everyone

[[thrall]]
name   = "scheduler"
exec   = ["./scheduler"]
grants = ["kv", "spawn"]             # the JetStream and KV of the app; starting and stopping children
```

The lord then gives every process it starts a key of its own (nkey), and the server admits nobody else
and lets each do only what its manifest entry says:

- **Who may call whom.** `calls` covers calls and casts. Without it a thrall may call nobody; it still
  answers whoever calls it. A `[[edge.http]]` server may call what its routes lead to.
- **Who is calling.** The caller's name is part of the subject, which the server checks against the
  key. A handler reads it from `ctx.Caller()`: `Is("runner")`, `Name`, `Operator`, or `String()` for a
  log. In TypeScript it is `ctx.caller` with `is("runner")`, `name`, `operator` and `String(ctx.caller)`,
  in Python `ctx.caller` with `is_("runner")`, `name`, `operator` and `str(ctx.caller)`. `from` in the envelope stays what the sender claims; never decide by it. An idempotency key
  belongs to its caller: two callers with the same key do not get each other's reply, and a confirmed
  cast of one does not swallow that of the other.
- **Who is answering.** Every request waits in an inbox of its own whose name nobody can guess, so only
  the thrall that was called can answer. This holds for `ctx.Call` and the thrall client; a request of
  your own on the connection (`ctx.NATS.Request`, `ctx.nats.request`) does not have it.
- **Refusals are immediate.** A call outside `calls`, `StartChild` without `spawn` and `Rebuild` of a log
  without `event_log_use = "rebuild"` return `thrall.ErrNotAllowed` at once (`NotAllowedError` is thrown
  in TypeScript and raised in Python). What goes past the SDK the
  server drops, and reports on the connection.
- **Runtime children** get a key too. `SpawnSpec` carries `Calls`, `Grants` and `EventLogUse` (`calls`,
  `grants` and `eventLogUse` in TypeScript, `event_log_use` in Python); the calls
  and grants cannot exceed those of the parent, except that the child may call its parent. Once a child is
  stopped or gone, its key opens nothing and every connection made with it is closed.
- **What the runtime stores is out of reach.** The lord's lease, the registry, the mailboxes and the event
  logs are in a NATS account that only the lord connects to. A thrall appends to its own event log, and
  with `event_log_use = "rebuild"` or `durable = true` it reads its own log or mailbox back; it cannot
  change or delete any of it, nor touch what belongs to another.
- **`kv` opens a JetStream of the app**, apart from the runtime's. `ctx.NATS` (`ctx.nats`) of such a thrall
  leads there, so KV and streams work as usual, and everybody with the grant shares them. Calls go through
  `ctx.Call` and `ctx.Cast`; the subjects of the thralls are not on that connection. A `Client` made from it
  finds the right one by itself. Without the grant the connection is that of the calls, and JetStream does
  not answer on it.
- **The operator CLI** has an identity of its own, `_operator`. `aether up` keeps its key in
  `.aether-operator.nk` (mode 0600, removed when the node ends) next to `.aether-endpoint`: whoever can read that
  file may call every thrall.

What this does not give you:

- **`spawn` makes a thrall trusted.** It may have any command run, and a program run by the same user can
  read the keys of others. The lord logs which thralls are trusted at start; give the right only to code
  you would trust with every name in the app.
- **A thrall can make noise.** It can have the server send an answer of JetStream's to another thrall or
  to the lord. It does not choose the content, so nobody takes it for a call, but as a heartbeat it counts:
  a thrall that hangs could be kept from being restarted that way.
- **A thrall sees who casts to those it may call.** Whoever may call a thrall with `durable = true` may ask
  for the state of its mailbox, and the answer can list the waiting casts by subject: who sent which
  operation, without the content. With `calls = ["*"]` that holds for every stream of the runtime.
- **Nothing here limits how much a thrall takes.** One can flood the server with requests or fill the disk
  through its own event log. Set the limits of the streams for that.
- **A confirmed cast can be blocked on purpose.** A mailbox drops a second message with the same id, and
  a thrall that may cast to it can send one with the id another sender is about to use. Keys nobody can
  guess prevent that. The same goes for an event appended under the id of the message it came from
  (`ctx.MsgID`): the sender chooses that id.
- **Keys travel in the environment**, one for each account the thrall connects to. A process of the same OS user can read another's environment, so
  thralls that must not trust each other need an OS user each, which a
  [launcher](#starting-a-thrall-without-a-shell) can give them. The SDK removes them from its own
  environment, so programs a thrall starts do not inherit it. **On Bun start programs with
  `env: process.env`**: without it `Bun.spawn` hands down the environment the thrall itself was started
  with, the keys included, and so do `spawnSync` and `execSync` in its older versions. A web `Worker`
  also starts with that environment unless it is given one: `new Worker(url, { env: { ...process.env } })`.
- **No streams for a browser.** A thrall may subscribe to its own subjects only, so an `SSEStream` on a
  bus with identities delivers nothing.
- **Not in C#, and only on the local bus.** The server refuses a C# thrall on a bus with identities.
  They work on the default embedded bus only: not with `mode = "external"`, `[nats.leaf]` or
  `[nats.security]`.
- **Names are stricter**: letters, digits, `_` and `-` in the names of the app and the thralls.

A Python thrall needs the `nkeys` package to sign in: `pip install 'nats-py[nkeys]'`. Go and TypeScript
need nothing more. **Upgrade the lord and the SDKs together**: with identities on, a thrall whose SDK is of another
version may find neither its mailbox nor its event log.

A durable thrall takes fewer casts a second with identities on than without, because the server hands them
over one by one. On a laptop a thrall in Go took about 67,000 a second instead of 150,000, in TypeScript
55,000 instead of 98,000 and in Python 32,000 instead of 72,000. Reading an event log back is slower in
TypeScript and Python as well (250,000 events a second instead of 840,000, and 125,000 instead of 181,000),
in Go it is faster.

Turning identities on or off changes the subject a durable mailbox listens on. The lord replaces an
empty mailbox on its own. One that still holds casts it keeps and refuses to start, because they would
be lost: run the app under the old setting until they are handled. Limits you set on the mailbox stay, and
so do the event logs. **The buckets and streams of the app do not move**: what it stored without identities is
out of its reach once they are on, and the other way round. Nothing is deleted, and the lord names what
it finds when you turn them on. A runnable example is [`examples/identity/`](./examples/identity/).

## Deliberately deferred

The runtime has conscious gaps, tracked in [ROADMAP.md](./ROADMAP.md): liveness beyond heartbeats
(`$SYS` events), `temporary` semantics inside group strategies, and thrall state persistence
(today durability covers the mailbox, not the state - see [Durability](#durability); event-sourced
rebuild covers the rest). Thrall-level fencing for orphaned singletons - once listed here - is **done** (both singleton
and lord-liveness fencing; see [Singleton fencing](#singleton-fencing-liveness-not-write-exclusivity)).
Overload protection is **done** too ([Overload](#overload-bounded-mailbox)); what it leaves open - a
watchdog for a stuck handler, account limits generated from the manifest, a dead-letter stream for
poison casts, the bound in the thin C# client - is listed in [DESIGN.md §14](./DESIGN.md).
