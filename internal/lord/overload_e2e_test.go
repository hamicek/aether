package lord

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/ether"
	"github.com/hamicek/aether/internal/registry"
	"github.com/hamicek/aether/sdk/go/thrall"
)

// These tests drive the bounded mailbox end to end: a real lord, real probe processes and the
// mailbox figures as the lord sees them, through the heartbeat into the registry. The SDK's own
// tests prove the mailbox's rules in process; these prove what an operator relies on - that one
// thrall's overload stays its own and its memory stays bounded.

// overloadLiveness heartbeats often, so the registry follows the mailbox closely, and tolerates
// many missed beats, so a loaded test machine cannot get a busy thrall reaped as stale.
var overloadLiveness = Liveness{HeartbeatIntervalMs: 250, StaleAfterMisses: 40}

// connect opens a connection of the test's own, apart from the one the lord uses, so the load a
// test puts on the bus never queues behind or in front of the lord's supervision traffic.
func connect(t *testing.T, eth *ether.Ether) *nats.Conn {
	t.Helper()
	nc, err := nats.Connect(eth.URL())
	if err != nil {
		t.Fatalf("nats.Connect: %v", err)
	}
	t.Cleanup(nc.Close)
	return nc
}

// latencyProbe is what a steady caller saw: how many calls it made, how many failed (the first
// failure kept for the report) and the slowest successful answer.
type latencyProbe struct {
	calls    int
	failures int
	firstErr error
	slowest  time.Duration
}

// probeLatency calls target.get every interval until ctx ends, one call at a time.
func probeLatency(ctx context.Context, client *thrall.Client, target string, interval, timeout time.Duration) latencyProbe {
	var p latencyProbe
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return p
		case <-tick.C:
		}
		asked := time.Now()
		_, err := client.Call(target, "get", nil, timeout)
		took := time.Since(asked)
		p.calls++
		if err != nil {
			p.failures++
			if p.firstErr == nil {
				p.firstErr = err
			}
			continue
		}
		p.slowest = max(p.slowest, took)
	}
}

// callOutcomes sorts the answers to calls into a flooded thrall: answered, refused as overloaded,
// and anything else (a timeout, above all), of which the first is kept for the report.
type callOutcomes struct {
	mu         sync.Mutex
	answered   int
	overloaded int
	other      int
	firstOther error
}

func (o *callOutcomes) record(err error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	switch {
	case err == nil:
		o.answered++
	case thrall.IsOverloaded(err):
		o.overloaded++
	default:
		o.other++
		if o.firstOther == nil {
			o.firstOther = err
		}
	}
}

// TestNoisyNeighbourOverloadStaysWithTheFlooder: two thralls on one node, one of them flooded with
// casts and calls far beyond what its slow handler works off. The flooder's mailbox fills up to its
// limit and no further, its callers are told "overloaded" at once instead of timing out, and its
// overload is counted where the operator looks for it. Its neighbour, a separate process with a
// mailbox of its own, answers every call throughout without noticing.
func TestNoisyNeighbourOverloadStaysWithTheFlooder(t *testing.T) {
	const (
		app        = "itest"
		mailboxMax = 100
		floodFor   = 3 * time.Second
		slowMs     = 10 // per cast: the flooder works off 100 casts a second

		castsPerTick = 100 // every castTick: about 20 000 casts a second, 200 times what it works off
		castTick     = 5 * time.Millisecond
		floodCallers = 4
		callPause    = 2 * time.Millisecond
		// Long enough for a call the mailbox admitted to wait out the casts ahead of it (at most
		// mailboxMax x slowMs), so a timeout can only mean a call that was neither answered nor refused.
		floodCallTimeout = 10 * time.Second

		quietInterval = 10 * time.Millisecond
		quietTimeout  = 2 * time.Second
		quietSlowest  = time.Second
	)
	eth := startEmbedded(t)
	m := &Manifest{
		App:      app,
		Strategy: "one_for_one",
		Liveness: overloadLiveness,
		Thralls: []ThrallSpec{
			{Name: "flooder", Cmd: probeCmd(t), Restart: "permanent", Scope: "local", MailboxMax: mailboxMax},
			{Name: "quiet", Cmd: probeCmd(t), Restart: "permanent", Scope: "local"},
		},
	}
	startLord(t, eth, m)
	waitReady(t, eth, "flooder")
	waitReady(t, eth, "quiet")
	reg, err := registry.Open(eth.State())
	if err != nil {
		t.Fatalf("registry.Open: %v", err)
	}
	floodClient := thrall.NewClient(connect(t, eth), app)
	quietClient := thrall.NewClient(connect(t, eth), app)

	ctx, cancel := context.WithTimeout(context.Background(), floodFor)
	defer cancel()
	var wg sync.WaitGroup

	var quiet latencyProbe
	wg.Add(1)
	go func() {
		defer wg.Done()
		quiet = probeLatency(ctx, quietClient, "quiet", quietInterval, quietTimeout)
	}()

	var castErr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		tick := time.NewTicker(castTick)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			for range castsPerTick {
				if err := floodClient.Cast("flooder", "slow", slowMs); err != nil {
					castErr = err
					return
				}
			}
		}
	}()

	var calls callOutcomes
	for range floodCallers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				_, err := floodClient.Call("flooder", "get", nil, floodCallTimeout)
				calls.record(err)
				time.Sleep(callPause)
			}
		}()
	}

	wg.Wait()
	floodEnd := time.Now()

	if castErr != nil {
		t.Fatalf("flooding casts: %v", castErr)
	}
	if quiet.failures != 0 || quiet.slowest >= quietSlowest {
		t.Errorf("the quiet neighbour: %d of %d calls failed (first: %v), slowest answer %v; want none failed and slowest under %v",
			quiet.failures, quiet.calls, quiet.firstErr, quiet.slowest, quietSlowest)
	}
	if calls.other != 0 || calls.overloaded == 0 {
		t.Errorf("calls to the flooder: %d answered, %d overloaded, %d otherwise (first: %v); want overloaded refusals and nothing else failing",
			calls.answered, calls.overloaded, calls.other, calls.firstOther)
	}

	// Read the flooder through the lord once the flood is over: the depth a heartbeat reports also
	// counts messages the client library has received and not yet handed to the mailbox, which under
	// a flood is a moving handful on top of the limit. Two heartbeats later nothing is arriving.
	var flooder registry.Entry
	settled := floodEnd.Add(2 * time.Duration(overloadLiveness.HeartbeatIntervalMs) * time.Millisecond).UnixMilli()
	waitFor(t, 10*time.Second, "a heartbeat of the flooder after the flood", func() bool {
		e, ok, err := reg.Get("flooder")
		if err != nil || !ok || e.UpdatedMs < settled {
			return false
		}
		flooder = e
		return true
	})
	if flooder.MailboxMax != mailboxMax || flooder.MailboxDepth > mailboxMax {
		t.Errorf("the flooder's mailbox after the flood: depth %d against limit %d, want a limit of %d and the depth within it",
			flooder.MailboxDepth, flooder.MailboxMax, mailboxMax)
	}
	if flooder.OverloadedTotal == 0 || flooder.DroppedTotal == 0 {
		t.Errorf("the flooder's overload as the lord sees it: %d calls refused, %d casts dropped; want both counted",
			flooder.OverloadedTotal, flooder.DroppedTotal)
	}
	if q, ok, err := reg.Get("quiet"); err != nil || !ok || q.OverloadedTotal != 0 || q.DroppedTotal != 0 {
		t.Errorf("the quiet neighbour's registry entry = %+v (ok %v, err %v), want no overload of its own", q, ok, err)
	}
	t.Logf("quiet: %d calls, slowest %v; flooder calls: %d answered, %d overloaded; flooder counted %d refused, %d dropped, %d dropped by the library",
		quiet.calls, quiet.slowest, calls.answered, calls.overloaded,
		flooder.OverloadedTotal, flooder.DroppedTotal, flooder.NatsDroppedTotal)
}

// TestOverloadMemoryStaysBoundedOnARealProcess: a thrall bounded to 100 messages and 1 MiB is sent
// over 100 MiB of casts while its handler is held, so nothing is worked off and everything it admits
// stays. The live heap of the process grows by what the mailbox holds and the client library's
// bounded buffer behind it, not by the flood.
func TestOverloadMemoryStaysBoundedOnARealProcess(t *testing.T) {
	const (
		app        = "itest"
		name       = "sink"
		mailboxMax = 100
		maxBytes   = 1 << 20
		castSize   = 16 << 10 // the byte limit binds before the message limit
		floodBytes = 100 << 20
		casts      = floodBytes / castSize
		heapBudget = 9 << 20
		callWait   = 5 * time.Second
	)
	eth := startEmbedded(t)
	m := &Manifest{
		App:      app,
		Strategy: "one_for_one",
		Liveness: overloadLiveness,
		Thralls: []ThrallSpec{{Name: name, Cmd: probeCmd(t), Restart: "permanent", Scope: "local",
			MailboxMax: mailboxMax, MailboxMaxBytes: maxBytes}},
	}
	startLord(t, eth, m)
	waitReady(t, eth, name)
	reg, err := registry.Open(eth.State())
	if err != nil {
		t.Fatalf("registry.Open: %v", err)
	}
	nc := connect(t, eth)
	client := thrall.NewClient(nc, app)

	baseline, err := thrall.CallInto[uint64](client, name, "mem", nil, callWait)
	if err != nil {
		t.Fatalf("baseline heap: %v", err)
	}

	held, err := nc.SubscribeSync("test.held." + name)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	type heapReply struct {
		heap uint64
		err  error
	}
	whileFull := make(chan heapReply, 1)
	go func() {
		heap, err := thrall.CallInto[uint64](client, name, "hold", nil, holdReleaseTimeout)
		whileFull <- heapReply{heap, err}
	}()
	if _, err := held.NextMsg(callWait); err != nil {
		t.Fatalf("the hold call never started: %v", err)
	}

	pad := strings.Repeat("x", castSize)
	for range casts {
		if err := client.Cast(name, "inc", pad); err != nil {
			t.Fatalf("cast: %v", err)
		}
	}
	if err := nc.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	// Every cast is accounted once it is held - in the mailbox or the library's buffer, both counted
	// in the depth, next to the hold call - or was dropped by the one or the other.
	var full registry.Entry
	waitFor(t, 60*time.Second, "every cast held or dropped", func() bool {
		e, ok, err := reg.Get(name)
		if err != nil || !ok || e.MailboxDepth+int(e.DroppedTotal+e.NatsDroppedTotal) != casts+1 {
			return false
		}
		full = e
		return true
	})
	if err := nc.Publish("test.release."+name, nil); err != nil {
		t.Fatalf("release: %v", err)
	}
	reply := <-whileFull
	if reply.err != nil {
		t.Fatalf("the hold call: %v", reply.err)
	}

	growth := int64(reply.heap) - int64(baseline)
	t.Logf("%d casts of %d KiB (%d MiB): depth %d, dropped %d, dropped by the library %d; live heap %.1f MiB -> %.1f MiB (+%.1f MiB)",
		casts, castSize>>10, floodBytes>>20, full.MailboxDepth, full.DroppedTotal, full.NatsDroppedTotal,
		mib(baseline), mib(reply.heap), float64(growth)/(1<<20))
	// The casts the byte limit lets in, next to the hold call: fewer than the message limit would.
	byteBound := 1 + maxBytes/castSize
	if full.MailboxDepth > byteBound || full.DroppedTotal == 0 {
		t.Errorf("the mailbox while full: depth %d, %d casts dropped; want the depth within the %d messages the byte limit holds and casts dropped",
			full.MailboxDepth, full.DroppedTotal, byteBound)
	}
	if growth >= heapBudget {
		t.Errorf("the live heap grew by %.1f MiB under the flood, want under %.0f MiB", float64(growth)/(1<<20), float64(heapBudget)/(1<<20))
	}
}

func mib(b uint64) float64 { return float64(b) / (1 << 20) }
