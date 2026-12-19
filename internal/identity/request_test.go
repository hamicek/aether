package identity_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/ether"
	"github.com/hamicek/aether/internal/identity"
	"github.com/hamicek/aether/internal/wire"
)

func connect(t *testing.T, eth *ether.Ether, name string, calls ...identity.Rule) *nats.Conn {
	t.Helper()
	keys, err := eth.Identities().Issue(ether.Rights{App: "app", Name: name, Calls: calls})
	if err != nil {
		t.Fatal(err)
	}
	opts, err := identity.Options(name, []byte(keys.Bus))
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

// pair returns the connections of a thrall "a" and of "b", which a may call (as it may "nobody").
func pair(t *testing.T) (a, b *nats.Conn) {
	t.Helper()
	eth, err := ether.Start(context.Background(), ether.Config{Mode: "embedded"}, ether.WithApp("app"), ether.WithIdentities())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(eth.Stop)
	return connect(t, eth, "a", identity.Rule{Target: "b"}, identity.Rule{Target: "nobody"}), connect(t, eth, "b")
}

// Whoever answered one request of a thrall must learn nothing about where it waits for the answer to
// another: the last token of the reply subject is a secret of that one request.
func TestEveryRequestHasASecretInbox(t *testing.T) {
	a, b := pair(t)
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
		rest, ok := strings.CutPrefix(<-replies, prefix)
		_, secret, _ := strings.Cut(rest, ".")
		if !ok || len(secret) != 32 || strings.Contains(secret, ".") {
			t.Fatalf("the reply is expected at %q after the prefix", rest)
		}
		secrets = append(secrets, secret)
	}
	if secrets[0][:8] == secrets[1][:8] {
		t.Errorf("two inboxes resemble each other: %v", secrets)
	}
	if n := a.NumSubscriptions(); n != 1 {
		t.Errorf("%d subscriptions, want one for all requests", n)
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
	a, b := pair(t)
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

// Requests that run at the same time each get the reply to their own question, and a second reply to
// one of them goes nowhere.
func TestConcurrentRequests(t *testing.T) {
	a, b := pair(t)
	if _, err := b.Subscribe(wire.DataFromAnyone("app", "b"), func(m *nats.Msg) {
		_ = m.Respond(m.Data)
		_ = m.Respond([]byte("again"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := b.Flush(); err != nil {
		t.Fatal(err)
	}
	var all sync.WaitGroup
	for i := range 50 {
		all.Add(1)
		go func() {
			defer all.Done()
			for j := range 20 {
				question := fmt.Sprintf("%d/%d", i, j)
				msg, err := identity.Request(a, wire.CallFrom("app", "b", "a", "x"), []byte(question), 5*time.Second)
				if err != nil || string(msg.Data) != question {
					t.Errorf("%s: %v, %v", question, msg, err)
				}
			}
		}()
	}
	all.Wait()
}

// A request does not wait out its timeout on a connection that is gone.
func TestRequestEndsWithItsConnection(t *testing.T) {
	a, b := pair(t)
	asked := make(chan struct{})
	if _, err := b.Subscribe(wire.DataFromAnyone("app", "b"), func(*nats.Msg) { close(asked) }); err != nil {
		t.Fatal(err)
	}
	if err := b.Flush(); err != nil {
		t.Fatal(err)
	}
	go func() {
		<-asked
		a.Close()
	}()
	start := time.Now()
	if _, err := identity.Request(a, wire.CallFrom("app", "b", "a", "x"), nil, 10*time.Second); !errors.Is(err, nats.ErrConnectionClosed) {
		t.Errorf("a request whose connection closed: %v", err)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("that took %s", took)
	}
	if _, err := identity.Request(a, wire.CallFrom("app", "b", "a", "x"), nil, time.Second); !errors.Is(err, nats.ErrConnectionClosed) {
		t.Errorf("a request on a closed connection: %v", err)
	}
}
