//go:build overloadperf

// Noisy neighbour latency harness. See doc.go for what it measures and why.
package overloadperf

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/ether"
	"github.com/hamicek/aether/internal/lord"
	"github.com/hamicek/aether/internal/registry"
	"github.com/hamicek/aether/sdk/go/thrall"
)

const (
	perfApp = "ovlperf"
	quiet   = "quiet"
	flooder = "flooder"

	// envThrall makes the re-executed test binary run the thrall instead of the tests.
	envThrall = "AETHER_OVERLOAD_PERF_THRALL"

	flooderMailboxMax = 100
	slowMs            = 10 // per flooding cast: the flooder works off 100 casts a second

	castsPerTick  = 100 // every castTick: about 20 000 casts a second, 200 times what it works off
	castTick      = 5 * time.Millisecond
	floodCallers  = 4
	callPause     = 2 * time.Millisecond
	floodCallWait = 10 * time.Second

	// Frequent heartbeats keep the lord's view of the flooder close behind it; the generous miss
	// count keeps a busy machine from getting a thrall reaped as stale.
	heartbeatInterval = 250 * time.Millisecond

	sampleEvery = 10 * time.Millisecond
	sampleWait  = 2 * time.Second

	// The SCADA target for the quiet thrall under a neighbour's flood.
	targetP99      = 50 * time.Millisecond
	targetOverCalm = 20 * time.Millisecond
)

func TestMain(m *testing.M) {
	if os.Getenv(envThrall) == "1" {
		runThrall()
		return
	}
	os.Exit(m.Run())
}

// runThrall is both thralls of the scenario (the lord names each through AETHER_NAME): `get`
// answers at once, `slow` sleeps for the payload's milliseconds.
func runThrall() {
	def := thrall.Def[int]{
		Init: func(*thrall.Ctx) (int, error) { return 0, nil },
		HandleCall: map[string]thrall.CallFn[int]{
			"get": func(_ json.RawMessage, s int, _ *thrall.Ctx) (any, int, error) { return s, s, nil },
		},
		HandleCast: map[string]thrall.CastFn[int]{
			"slow": func(p json.RawMessage, s int, _ *thrall.Ctx) (int, error) {
				var ms int
				if err := json.Unmarshal(p, &ms); err != nil {
					return s, fmt.Errorf("slow: payload must be milliseconds: %w", err)
				}
				time.Sleep(time.Duration(ms) * time.Millisecond)
				return s, nil
			},
		},
	}
	if err := thrall.Start(def); err != nil {
		os.Exit(2)
	}
}

func phaseDuration() time.Duration {
	if v := os.Getenv("AETHER_PERF_SECONDS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return time.Duration(n) * time.Second
		}
	}
	return 5 * time.Second
}

// TestQuietLatencyUnderNeighbourFlood samples the quiet thrall's call latency on a calm node, then
// again while the flooder next to it is flooded, and holds the result against the SCADA target.
func TestQuietLatencyUnderNeighbourFlood(t *testing.T) {
	phase := phaseDuration()

	eth, err := ether.Start(context.Background(), ether.Config{Mode: "embedded"})
	if err != nil {
		t.Fatalf("ether start: %v", err)
	}
	defer eth.Stop()

	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	cmd := envThrall + "=1 " + exe
	l, err := lord.New(&lord.Manifest{
		App:      perfApp,
		Strategy: "one_for_one",
		Liveness: lord.Liveness{HeartbeatIntervalMs: int(heartbeatInterval / time.Millisecond), StaleAfterMisses: 40},
		Thralls: []lord.ThrallSpec{
			{Name: flooder, Cmd: cmd, Restart: "permanent", Scope: "local", MailboxMax: flooderMailboxMax},
			{Name: quiet, Cmd: cmd, Restart: "permanent", Scope: "local"},
		},
	}, eth)
	if err != nil {
		t.Fatalf("lord: %v", err)
	}
	lordCtx, stopLord := context.WithCancel(context.Background())
	defer stopLord()
	if err := l.Start(lordCtx); err != nil {
		t.Fatalf("lord start: %v", err)
	}
	defer l.Stop()

	quietClient := thrall.NewClient(connect(t, eth), perfApp)
	floodClient := thrall.NewClient(connect(t, eth), perfApp)
	for _, name := range []string{quiet, flooder} {
		awaitAnswer(t, quietClient, name)
	}
	// Warm up the call path (connections, the first replies) before anything is measured.
	sample(context.Background(), quietClient, 50)

	calmCtx, endCalm := context.WithTimeout(context.Background(), phase)
	calm := sampleFor(calmCtx, quietClient)
	endCalm()

	floodCtx, endFlood := context.WithTimeout(context.Background(), phase)
	outcome := flood(floodCtx, floodClient)
	flooded := sampleFor(floodCtx, quietClient)
	endFlood()
	outcome.wait()
	fl := settledEntry(t, eth, flooder, time.Now().Add(2*heartbeatInterval))

	t.Logf("quiet thrall, call every %v, %v per phase", sampleEvery, phase)
	t.Logf("  %-7s %6s %9s %9s %9s %9s", "phase", "calls", "failed", "p50", "p99", "max")
	t.Logf("  %-7s %6d %9d %9s %9s %9s", "calm", calm.calls(), calm.failed, calm.pct(0.50), calm.pct(0.99), calm.pct(1))
	t.Logf("  %-7s %6d %9d %9s %9s %9s", "flood", flooded.calls(), flooded.failed, flooded.pct(0.50), flooded.pct(0.99), flooded.pct(1))
	t.Logf("flooder (mailbox_max %d): %d casts sent, calls %d answered / %d overloaded / %d otherwise; lord counted %d refused, %d dropped, %d dropped by the library",
		flooderMailboxMax, outcome.casts.Load(), outcome.answered.Load(), outcome.overloaded.Load(), outcome.other.Load(),
		fl.OverloadedTotal, fl.DroppedTotal, fl.NatsDroppedTotal)

	// A flood that never filled the flooder's mailbox proves nothing about the neighbour: the
	// verdict requires that it bit, both for the flooder's callers and in what the lord counted.
	floodBit := outcome.overloaded.Load() > 0 && fl.DroppedTotal > 0
	p99Calm, p99Flood := calm.pct(0.99), flooded.pct(0.99)
	limit := min(targetP99, p99Calm+targetOverCalm)
	met := flooded.failed == 0 && calm.failed == 0 && p99Flood < targetP99 && p99Flood <= p99Calm+targetOverCalm
	verdict := "PASS"
	if !met || !floodBit {
		verdict = "FAIL"
	}
	t.Logf("target: p99 under flood < %v and <= calm p99 + %v (here %v), with the flood biting: %s", targetP99, targetOverCalm, limit, verdict)
	if !floodBit {
		t.Errorf("the flood never bit: the flooder's callers got %d overloaded and the lord counted %d dropped casts, want both above zero",
			outcome.overloaded.Load(), fl.DroppedTotal)
	}
	if !met {
		t.Errorf("the quiet thrall missed the target: p99 %v under flood against %v calm, %d failed calls", p99Flood, p99Calm, calm.failed+flooded.failed)
	}
}

func connect(t *testing.T, eth *ether.Ether) *nats.Conn {
	t.Helper()
	nc, err := nats.Connect(eth.URL())
	if err != nil {
		t.Fatalf("nats connect: %v", err)
	}
	t.Cleanup(nc.Close)
	return nc
}

// settledEntry is a thrall's registry entry as the lord wrote it from a heartbeat at or after since,
// so the counters include everything up to then.
func settledEntry(t *testing.T, eth *ether.Ether, name string, since time.Time) registry.Entry {
	t.Helper()
	reg, err := registry.Open(eth.Conn())
	if err != nil {
		t.Fatalf("registry: %v", err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		e, ok, err := reg.Get(name)
		if err == nil && ok && e.UpdatedMs >= since.UnixMilli() {
			return e
		}
		if time.Now().After(deadline) {
			t.Fatalf("no heartbeat of %s reached the registry after %v", name, since.Format(time.TimeOnly))
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// awaitAnswer waits until a thrall answers a call, i.e. until the lord has it up and subscribed.
func awaitAnswer(t *testing.T, client *thrall.Client, name string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := client.Call(name, "get", nil, 200*time.Millisecond); err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("thrall %s never answered", name)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// latencies are the answers one sampling phase got, and how many calls it lost.
type latencies struct {
	took   []time.Duration
	failed int
}

func (l latencies) calls() int { return len(l.took) + l.failed }

// pct is the p-th percentile of the answered calls by the nearest-rank method (1 is the maximum).
func (l latencies) pct(p float64) time.Duration {
	if len(l.took) == 0 {
		return 0
	}
	sorted := slices.Clone(l.took)
	slices.Sort(sorted)
	rank := int(math.Ceil(p*float64(len(sorted)))) - 1
	return sorted[max(rank, 0)].Round(10 * time.Microsecond)
}

// sampleFor calls quiet.get every sampleEvery until ctx ends.
func sampleFor(ctx context.Context, client *thrall.Client) latencies {
	return sample(ctx, client, math.MaxInt)
}

// sample calls quiet.get every sampleEvery, at most n times or until ctx ends, one call at a time.
func sample(ctx context.Context, client *thrall.Client, n int) latencies {
	var l latencies
	tick := time.NewTicker(sampleEvery)
	defer tick.Stop()
	for range n {
		select {
		case <-ctx.Done():
			return l
		case <-tick.C:
		}
		asked := time.Now()
		if _, err := client.Call(quiet, "get", nil, sampleWait); err != nil {
			l.failed++
			continue
		}
		l.took = append(l.took, time.Since(asked))
	}
	return l
}

// floodOutcome counts what the flood sent and how the flooder answered its calls.
type floodOutcome struct {
	wg         sync.WaitGroup
	casts      atomic.Int64
	answered   atomic.Int64
	overloaded atomic.Int64
	other      atomic.Int64
}

// wait returns once every flooding goroutine has stopped, the calls still waiting in the flooder's
// mailbox answered.
func (o *floodOutcome) wait() { o.wg.Wait() }

// flood sends the flooder slow casts and calls until ctx ends.
func flood(ctx context.Context, client *thrall.Client) *floodOutcome {
	o := &floodOutcome{}
	o.wg.Add(1)
	go func() {
		defer o.wg.Done()
		tick := time.NewTicker(castTick)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			for range castsPerTick {
				if client.Cast(flooder, "slow", slowMs) == nil {
					o.casts.Add(1)
				}
			}
		}
	}()
	for range floodCallers {
		o.wg.Add(1)
		go func() {
			defer o.wg.Done()
			for ctx.Err() == nil {
				_, err := client.Call(flooder, "get", nil, floodCallWait)
				switch {
				case err == nil:
					o.answered.Add(1)
				case thrall.IsOverloaded(err):
					o.overloaded.Add(1)
				default:
					o.other.Add(1)
				}
				time.Sleep(callPause)
			}
		}()
	}
	return o
}
