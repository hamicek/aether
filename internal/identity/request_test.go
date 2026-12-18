package identity_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/ether"
	"github.com/hamicek/aether/internal/identity"
	"github.com/hamicek/aether/internal/wire"
)

func connect(t *testing.T, eth *ether.Ether, name string, calls ...identity.Rule) *nats.Conn {
	t.Helper()
	seed, err := eth.Identities().Issue(ether.Rights{App: "app", Name: name, Calls: calls})
	if err != nil {
		t.Fatal(err)
	}
	opts, err := identity.Options(name, []byte(seed))
	if err != nil {
		t.Fatal(err)
	}
	nc, err := nats.Connect(eth.URL(), opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	return nc
}

// Whoever answered one request of a thrall must learn nothing about where it waits for the answer to
// another: not the same inbox, nor one that shares more than the identity's prefix.
func TestRequestsShareNoInbox(t *testing.T) {
	eth, err := ether.Start(context.Background(), ether.Config{Mode: "embedded"}, ether.WithApp("app"), ether.WithIdentities())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(eth.Stop)
	a, b := connect(t, eth, "a", identity.Rule{Target: "b"}, identity.Rule{Target: "nobody"}), connect(t, eth, "b")
	replies := make(chan string, 2)
	if _, err := b.Subscribe(wire.DataFromAnyone("app", "b"), func(m *nats.Msg) {
		replies <- m.Reply
		_ = m.Respond([]byte("yes"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := b.Flush(); err != nil {
		t.Fatal(err)
	}
	prefix := wire.IdentityInbox("a") + "."
	var secrets []string
	for range 2 {
		msg, err := identity.Request(a, wire.CallFrom("app", "b", "a", "x"), nil, 2*time.Second)
		if err != nil || string(msg.Data) != "yes" {
			t.Fatalf("request: %v, %v", msg, err)
		}
		secret, ok := strings.CutPrefix(<-replies, prefix)
		if !ok || len(secret) != 32 || strings.Contains(secret, ".") {
			t.Fatalf("the reply is expected at %q after the prefix", secret)
		}
		secrets = append(secrets, secret)
	}
	if secrets[0][:8] == secrets[1][:8] {
		t.Errorf("two inboxes resemble each other: %v", secrets)
	}
	if n := a.NumSubscriptions(); n != 0 {
		t.Errorf("%d subscriptions left behind", n)
	}

	start := time.Now()
	if _, err := identity.Request(a, wire.CallFrom("app", "nobody", "a", "x"), nil, 5*time.Second); !errors.Is(err, nats.ErrNoResponders) {
		t.Errorf("nobody to answer: %v", err)
	}
	if took := time.Since(start); took > time.Second {
		t.Errorf("that took %s", took)
	}
}

func TestRequestTimesOut(t *testing.T) {
	eth, err := ether.Start(context.Background(), ether.Config{Mode: "embedded"}, ether.WithApp("app"), ether.WithIdentities())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(eth.Stop)
	a, b := connect(t, eth, "a", identity.Rule{Target: "b"}), connect(t, eth, "b")
	if _, err := b.SubscribeSync(wire.DataFromAnyone("app", "b")); err != nil {
		t.Fatal(err)
	}
	if err := b.Flush(); err != nil {
		t.Fatal(err)
	}
	if _, err := identity.Request(a, wire.CallFrom("app", "b", "a", "x"), nil, 50*time.Millisecond); !errors.Is(err, nats.ErrTimeout) {
		t.Errorf("a silent target: %v", err)
	}
}
