#!/usr/bin/env bash
# Noisy neighbour latency harness (build tag `overloadperf`, out of normal CI). Runs a real lord with
# two thralls on one node, floods one of them far beyond what it works off and measures the p99
# call latency of the other, calm and under the flood. Fails when the SCADA target is missed: p99
# under the flood below 50 ms and at most 20 ms above the calm p99. See examples/overload-perf/doc.go.
#
# Usage: scripts/overload-perf.sh [seconds]
#   seconds: length of each phase, calm and flood (default 5)
set -euo pipefail

seconds="${1:-5}"

# Go may not be on PATH on this machine; fall back to mise.
if command -v go >/dev/null 2>&1; then
  GO=(go)
else
  GO=(mise exec go@latest -- go)
fi
export GOTOOLCHAIN=local
export AETHER_PERF_SECONDS="$seconds"

cd "$(dirname "$0")/.."
exec "${GO[@]}" test -tags overloadperf -count=1 -run TestQuietLatencyUnderNeighbourFlood -timeout 5m -v ./examples/overload-perf/
