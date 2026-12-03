// Package overloadperf is a build-tagged (overloadperf) latency harness for the bounded mailbox. It
// measures the one number a SCADA node cares about when a neighbour misbehaves: the p99 latency of
// calls to a quiet thrall, first on a calm node and then while another thrall on the same node is
// flooded far beyond what it can work off.
//
// The scenario runs a real lord over embedded NATS with two thralls as separate OS processes (the
// test binary re-executes itself as each): "flooder", bounded to 100 messages and handling casts
// slowly, and "quiet", a plain thrall. The flood is casts and calls together; the flooder's mailbox
// stays full, its callers are refused "overloaded" and its surplus casts are dropped. The quiet
// thrall is sampled with a call every 10 ms in both phases.
//
// The target is p99 under the flood below 50 ms and at most 20 ms above the calm p99; the harness
// fails when it is missed, and also when the flood never bit (no caller of the flooder was refused
// "overloaded", or the lord counted no dropped cast), since a quiet neighbour then proves nothing. Run it with scripts/overload-perf.sh (or `go test -tags overloadperf -run
// TestQuietLatencyUnderNeighbourFlood -v ./examples/overload-perf/`). Each phase lasts
// AETHER_PERF_SECONDS (default 5).
package overloadperf
