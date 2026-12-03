package lord

import (
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/registry"
	"github.com/hamicek/aether/internal/wire"
)

// TestPoisonDurableCastGivenUpAcrossRestarts drives the delivery ledger end to end: a durable cast
// whose handler panics takes the real thrall process down on every delivery, and the lord restarts
// it each time. After max_deliver handler starts the thrall gives the cast up instead of running it
// again - the crash loop ends, the cast is gone from the stream, poison_total reaches the registry
// through the heartbeat, and the casts sent afterwards are handled as usual.
func TestPoisonDurableCastGivenUpAcrossRestarts(t *testing.T) {
	const (
		app        = "itest"
		name       = "probe"
		maxDeliver = 3
		ackWait    = time.Second // how soon the cast a crash left unacknowledged comes back
	)
	eth := startEmbedded(t)
	nc := eth.Conn()
	started, err := nc.SubscribeSync("test.probe.started")
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	m := &Manifest{
		App:      app,
		Strategy: "one_for_one",
		// The crash loop is to be ended by max_deliver, not by the lord giving up: leave it room for
		// every restart the poison cast causes, and then some.
		RestartIntensity: Intensity{Max: 4 * maxDeliver, WithinMs: 60_000},
		Thralls: []ThrallSpec{{Name: name, Cmd: probeCmd(t), Restart: "permanent", Scope: "local",
			Durable: true, MaxDeliver: maxDeliver}},
	}
	startLord(t, eth, m)
	waitReady(t, eth, name)

	// The thrall created its consumer with the SDK's AckWait of 30 s. Shorten it, so a cast left
	// unacknowledged by a crash comes back within the test; the restarted processes attach to the
	// consumer as it is and read the AckWait back.
	js, err := nc.JetStream()
	if err != nil {
		t.Fatalf("JetStream: %v", err)
	}
	stream := wire.Stream(app, name)
	ci, err := js.ConsumerInfo(stream, name)
	if err != nil {
		t.Fatalf("ConsumerInfo: %v", err)
	}
	cfg := ci.Config
	cfg.AckWait = ackWait
	if _, err := js.UpdateConsumer(stream, &cfg); err != nil {
		t.Fatalf("UpdateConsumer: %v", err)
	}
	if _, err := started.NextMsg(5 * time.Second); err != nil {
		t.Fatalf("the first start of the thrall was not announced: %v", err)
	}

	cast(t, nc, app, name, "panic")

	reg, err := registry.Open(nc)
	if err != nil {
		t.Fatalf("registry.Open: %v", err)
	}
	waitFor(t, 30*time.Second, "the poison cast given up and reported in the registry", func() bool {
		e, ok, err := reg.Get(name)
		return err == nil && ok && e.PoisonTotal == 1
	})
	waitFor(t, 5*time.Second, "the poison cast gone from the stream", func() bool {
		si, err := js.StreamInfo(stream)
		return err == nil && si.State.Msgs == 0
	})

	// Every handler start but the last one that gave up crashed the thrall: max_deliver restarts.
	restarts := 0
	for {
		if _, err := started.NextMsg(500 * time.Millisecond); err != nil {
			break
		}
		restarts++
	}
	if restarts != maxDeliver {
		t.Fatalf("the thrall was restarted %d times, want %d (one per handler start of the poison cast)", restarts, maxDeliver)
	}

	// The thrall lives on and its mailbox works: casts sent now are handled.
	cast(t, nc, app, name, "inc")
	cast(t, nc, app, name, "inc")
	waitFor(t, 5*time.Second, "casts after the poison one handled", func() bool {
		v, ok := tryCallInt(nc, app, name, "get")
		return ok && v == 2
	})
	waitFor(t, 5*time.Second, "every cast acknowledged", func() bool {
		ci, err := js.ConsumerInfo(stream, name)
		return err == nil && ci.NumAckPending == 0 && ci.NumPending == 0
	})
	if e, ok, err := reg.Get(name); err != nil || !ok || e.PoisonTotal != 1 {
		t.Fatalf("registry entry = %+v (ok %v, err %v), want poison_total still 1", e, ok, err)
	}
	if _, err := started.NextMsg(100 * time.Millisecond); !errors.Is(err, nats.ErrTimeout) {
		t.Fatalf("the thrall restarted again after the poison cast was given up (err %v)", err)
	}
}
