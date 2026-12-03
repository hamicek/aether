# overload-perf - measured snapshot

p99 call latency of a quiet thrall while its neighbour on the same node is flooded far
beyond what it can work off (AE-086, the bounded mailbox). See `doc.go` for the scenario.

## Setup

- A real lord over embedded NATS, two thralls as separate OS processes:
  - **flooder**, `mailbox_max = 100`, a cast handler that sleeps 10 ms (it works off about
    100 casts a second), flooded with casts and calls together;
  - **quiet**, a plain thrall with default limits.
- The quiet thrall is called every 10 ms, first on a calm node, then under the flood.
- 5 s per phase.
- Target: p99 under the flood **< 50 ms** and **<= calm p99 + 20 ms**. The harness also
  fails when the flood never bit (no call refused `overloaded`, or no cast dropped).

## Run 1

| Phase | Failed calls | p50 | p99 | max |
|---|---|---|---|---|
| calm | 0 | 440 us | 1.04 ms | 2.04 ms |
| flood | 0 | 450 us | **2.42 ms** | 5.59 ms |

The flooder: 99,900 casts sent, 257 calls refused `overloaded`, ~99,300 casts dropped by
the mailbox, 0 dropped by the NATS client library. PASS.

## A later run, after the review fixes

| Phase | p99 |
|---|---|
| calm | 1.5 ms |
| flood | **1.39 ms** |

The flooder: 168 calls refused, 99,322 casts dropped. PASS.

## Reading these numbers honestly

- One development machine (Apple M4 Max), embedded NATS on the same box: no network between
  the lord, the bus and the thralls. A remote cluster adds its round-trip to every call.
- The numbers vary from run to run; in the second run the flood p99 even came out below the
  calm one. What holds across runs is the margin: both p99 values stay far below the 50 ms
  target, and the flooder's refusals and drops show the flood did reach its limit.
- This measures isolation between thralls on one node, not throughput. A handler that eats
  the CPU or the memory a neighbour needs is the OS's to bound (see DESIGN.md §13d).

## Reproduce

```bash
scripts/overload-perf.sh        # 5 s per phase
scripts/overload-perf.sh 10     # 10 s per phase
```

or `go test -tags overloadperf -run TestQuietLatencyUnderNeighbourFlood -v ./examples/overload-perf/`
(`AETHER_PERF_SECONDS` sets the phase length).
