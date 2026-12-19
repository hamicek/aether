package thrall

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/ether"
	"github.com/hamicek/aether/internal/identity"
	"github.com/hamicek/aether/internal/obs"
	"github.com/hamicek/aether/internal/wire"
)

// identifiedBus is a bus with identities and one thrall "me" of the app "app" on it, run in this
// process; everyone else on it is a bare client.
type identifiedBus struct {
	t   *testing.T
	eth *ether.Ether
}

func startIdentifiedBus(t *testing.T) *identifiedBus {
	t.Helper()
	eth, err := ether.Start(context.Background(), ether.Config{Mode: "embedded"}, ether.WithApp("app"), ether.WithIdentities())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(eth.Stop)
	return &identifiedBus{t: t, eth: eth}
}

// run starts the thrall "me" with the given rights, as the lord would start it.
func (b *identifiedBus) run(r ether.Rights, start func() error) {
	b.t.Helper()
	r.App, r.Name = "app", "me"
	keys, err := b.eth.Identities().Issue(r)
	if err != nil {
		b.t.Fatal(err)
	}
	told := wire.Rights{Calls: []string{}, Spawn: r.Spawn, Replay: r.Replay}
	for _, rule := range r.Calls {
		told.Calls = append(told.Calls, rule.String())
	}
	b.t.Setenv("AETHER_NATS_URL", b.eth.URL())
	b.t.Setenv("AETHER_APP", "app")
	b.t.Setenv("AETHER_NAME", "me")
	b.t.Setenv(wire.EnvNkey, keys.Bus)
	b.t.Setenv(wire.EnvNkeyStorage, keys.Storage)
	b.t.Setenv(wire.EnvNkeyKV, keys.KV)
	b.t.Setenv(wire.EnvRights, string(mustMarshal(told)))
	b.t.Setenv(obs.EnvHeartbeatIntervalMs, "100")
	if r.Durable {
		b.t.Setenv("AETHER_DURABLE", "1")
	}
	done := make(chan error, 1)
	go func() { done <- start() }()
	b.t.Cleanup(func() {
		_ = b.eth.Conn().Publish(wire.Ctl("me"), mustJSON(wire.Envelope{V: 1, Kind: wire.KindCtl, Op: "drain"}))
		select {
		case err := <-done:
			if err != nil {
				b.t.Errorf("the thrall stopped with: %v", err)
			}
		case <-time.After(5 * time.Second):
			b.t.Error("the thrall did not stop on drain")
		}
	})
	if _, err := b.operator().Call("me", "_ready_probe", nil, time.Second, WithWaitForTarget(5*time.Second)); err != nil {
		var answered *CallError
		if !errors.As(err, &answered) {
			b.t.Fatalf("the thrall did not become ready: %v", err)
		}
	}
}

func (b *identifiedBus) client(name, seed string, err error) *Client {
	b.t.Helper()
	if err != nil {
		b.t.Fatal(err)
	}
	opts, err := identity.Options(name, []byte(seed))
	if err != nil {
		b.t.Fatal(err)
	}
	nc, err := nats.Connect(b.eth.URL(), opts...)
	if err != nil {
		b.t.Fatal(err)
	}
	b.t.Cleanup(nc.Close)
	return NewClient(nc, "app")
}

// thrall is a client with the identity of another thrall, which may call anyone.
func (b *identifiedBus) thrall(name string) *Client {
	b.t.Helper()
	keys, err := b.eth.Identities().Issue(ether.Rights{App: "app", Name: name, Calls: []identity.Rule{{Target: identity.Any}}})
	return b.client(name, keys.Bus, err)
}

func (b *identifiedBus) operator() *Client {
	b.t.Helper()
	seed, err := b.eth.Identities().IssueOperator("app")
	return b.client(wire.OperatorCaller, seed, err)
}

// callers collects who the handlers of a thrall saw, in order.
type callers struct {
	mu   sync.Mutex
	seen []Identity
}

func (c *callers) add(ctx *Ctx) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seen = append(c.seen, ctx.Caller())
}

func (c *callers) all() []Identity {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.seen)
}

// Every kind of thrall learns who sent the message it handles.
func TestCallerInEveryKindOfThrall(t *testing.T) {
	general := func(c *callers) Def[int] {
		return Def[int]{Name: "me",
			Init: func(ctx *Ctx) (int, error) {
				if ctx.Caller().Known() {
					return 0, errors.New("init has a caller")
				}
				return 0, nil
			},
			HandleCall: map[string]CallFn[int]{"ask": func(_ json.RawMessage, s int, ctx *Ctx) (any, int, error) { c.add(ctx); return nil, s, nil }},
			HandleCast: map[string]CastFn[int]{"tell": func(_ json.RawMessage, s int, ctx *Ctx) (int, error) { c.add(ctx); return s, nil }},
		}
	}
	reaction := func(c *callers) Reaction[int] {
		return Reaction[int]{Fn: func(_ Event, d int, ctx *Ctx) (Outcome[int], error) {
			c.add(ctx)
			return Outcome[int]{Data: d}, nil
		}}
	}
	for name, kind := range map[string]struct {
		rights ether.Rights
		calls  bool
		start  func(c *callers) error
	}{
		"general": {calls: true, start: func(c *callers) error { return Start(general(c)) }},
		"durable": {calls: true, rights: ether.Rights{Durable: true}, start: func(c *callers) error { return Start(general(c)) }},
		"state machine": {calls: true, start: func(c *callers) error {
			return StartFSM(FSM[int]{Name: "me", Initial: "on", Init: func(*Ctx) (int, error) { return 0, nil },
				States: map[string]State[int]{"on": {On: map[string]Reaction[int]{"ask": reaction(c), "tell": reaction(c)}}}})
		}},
		"event manager": {start: func(c *callers) error {
			return StartEvent(EventManager{Name: "me", Handlers: []Handler{{Name: "h", Init: func(*Ctx) (any, error) { return nil, nil },
				HandleEvent: func(_ Event, s any, ctx *Ctx) (any, error) { c.add(ctx); return s, nil }}}})
		}},
	} {
		t.Run(name, func(t *testing.T) {
			b := startIdentifiedBus(t)
			if kind.rights.Durable {
				js, err := b.eth.State().JetStream()
				if err != nil {
					t.Fatal(err)
				}
				// As the lord provisions them; the thrall has no right to.
				if _, err := js.CreateKeyValue(&nats.KeyValueConfig{Bucket: wire.DeliveryBucket}); err != nil {
					t.Fatal(err)
				}
				if _, err := js.AddStream(&nats.StreamConfig{Name: wire.Stream("app", "me"), Subjects: []string{wire.CastsFromAnyone("app", "me")}, Retention: nats.WorkQueuePolicy}); err != nil {
					t.Fatal(err)
				}
				if _, err := js.AddConsumer(wire.Stream("app", "me"), &nats.ConsumerConfig{Durable: "me", AckPolicy: nats.AckExplicitPolicy}); err != nil {
					t.Fatal(err)
				}
				if err := b.eth.Identities().OpenMailbox("me"); err != nil {
					t.Fatal(err)
				}
			}
			var c callers
			b.run(kind.rights, func() error { return kind.start(&c) })
			var want []Identity
			for _, from := range []struct {
				client *Client
				is     Identity
			}{{b.thrall("a"), Identity{Name: "a"}}, {b.operator(), Identity{Operator: true}}} {
				if kind.calls {
					if _, err := from.client.Call("me", "ask", nil, 2*time.Second); err != nil {
						t.Fatal(err)
					}
					want = append(want, from.is)
				}
				if err := from.client.Cast("me", "tell", nil); err != nil {
					t.Fatal(err)
				}
				want = append(want, from.is)
				for deadline := time.Now().Add(5 * time.Second); len(c.all()) < len(want) && time.Now().Before(deadline); {
					time.Sleep(5 * time.Millisecond)
				}
			}
			if got := c.all(); !slices.Equal(got, want) {
				t.Errorf("the handlers saw %v, want %v", got, want)
			}
		})
	}
}

// A web thrall runs its calls concurrently, along a path of its own.
func TestCallerOfAConcurrentCall(t *testing.T) {
	b := startIdentifiedBus(t)
	var c callers
	def := Def[int]{Name: "me", Init: func(*Ctx) (int, error) { return 0, nil },
		HandleCall: map[string]CallFn[int]{"ask": func(_ json.RawMessage, s int, ctx *Ctx) (any, int, error) { c.add(ctx); return nil, s, nil }}}
	b.run(ether.Rights{}, func() error { return run(def, dispatch{concurrency: 4}) })
	if _, err := b.thrall("a").Call("me", "ask", nil, 2*time.Second); err != nil {
		t.Fatal(err)
	}
	if got := c.all(); !slices.Equal(got, []Identity{{Name: "a"}}) {
		t.Errorf("the handler saw %v", got)
	}
}

// What the manifest does not allow fails at once. The server drops such a message without a word, so
// the thrall would otherwise sit out the whole timeout.
func TestNotAllowedFailsAtOnce(t *testing.T) {
	b := startIdentifiedBus(t)
	var ctx *Ctx
	b.run(ether.Rights{Calls: []identity.Rule{{Target: "friend"}}, EventLog: true}, func() error {
		return Start(Def[int]{Name: "me", Init: func(c *Ctx) (int, error) { ctx = c; return 0, nil }})
	})
	const timeout = 3 * time.Second
	for what, do := range map[string]func() error{
		"Call": func() error { _, err := ctx.Call("stranger", "x", nil, timeout); return err },
		"Call that waits": func() error {
			_, err := ctx.Call("stranger", "x", nil, timeout, WithWaitForTarget(timeout))
			return err
		},
		"Cast":          func() error { return ctx.Cast("stranger", "x", nil) },
		"CastConfirmed": func() error { return ctx.CastConfirmed("stranger", "x", nil, timeout) },
		"another app":   func() error { return ctx.Cast("friend", "x", nil, InApp("other")) },
		"StartChild":    func() error { _, err := ctx.StartChild(wire.SpawnSpec{Name: "c", Cmd: "true"}, timeout); return err },
		"StopChild":     func() error { return ctx.StopChild("c", timeout) },
		"Rebuild": func() error {
			_, err := Rebuild(ctx, 0, func(json.RawMessage, int) (int, error) { return 0, nil })
			return err
		},
	} {
		start := time.Now()
		if err := do(); !errors.Is(err, ErrNotAllowed) {
			t.Errorf("%s: %v, want ErrNotAllowed", what, err)
		}
		if took := time.Since(start); took > time.Second {
			t.Errorf("%s took %s to be refused", what, took)
		}
	}
	if err := ctx.Cast("friend", "x", nil); err != nil {
		t.Errorf("an allowed cast: %v", err)
	}
}

// Two callers that use the same idempotency key are two operations, and that includes the operator
// and a thrall that happens to be named after it.
func TestIdempotencyKeyBelongsToItsCaller(t *testing.T) {
	b := startIdentifiedBus(t)
	b.run(ether.Rights{}, func() error {
		return Start(Def[int]{Name: "me", Idempotent: true, Init: func(*Ctx) (int, error) { return 0, nil },
			HandleCall: map[string]CallFn[int]{
				"next":  func(_ json.RawMessage, s int, _ *Ctx) (any, int, error) { return s + 1, s + 1, nil },
				"total": func(_ json.RawMessage, s int, _ *Ctx) (any, int, error) { return s, s, nil },
			},
			HandleCast: map[string]CastFn[int]{"add": func(_ json.RawMessage, s int, _ *Ctx) (int, error) { return s + 100, nil }},
		})
	})
	for i, c := range []*Client{b.thrall("a"), b.thrall("operator"), b.operator()} {
		answers := func(op string, want int, opts ...SendOption) {
			t.Helper()
			raw, err := c.Call("me", op, nil, 2*time.Second, opts...)
			if err != nil {
				t.Fatal(err)
			}
			if string(raw) != string(mustMarshal(want)) {
				t.Errorf("caller %d: %s answered %s, want its own %d", i, op, raw, want)
			}
		}
		for range 2 {
			answers("next", i*101+1, WithIdempotencyKey("call"))
		}
		for range 2 {
			if err := c.Cast("me", "add", nil, WithIdempotencyKey("cast")); err != nil {
				t.Fatal(err)
			}
		}
		answers("total", (i+1)*101) // the casts came before it on the same connection
	}
}

// A definition with a name of its own would receive on subjects the server does not let it have. It
// says so instead of running deaf.
func TestDefinitionNamedOtherwiseThanItsIdentity(t *testing.T) {
	b := startIdentifiedBus(t)
	keys, err := b.eth.Identities().Issue(ether.Rights{App: "app", Name: "me"})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("AETHER_NATS_URL", b.eth.URL())
	t.Setenv("AETHER_APP", "app")
	t.Setenv("AETHER_NAME", "me")
	t.Setenv(wire.EnvNkey, keys.Bus)
	t.Setenv(wire.EnvRights, `{"calls":[]}`)
	done := make(chan error, 1)
	go func() { done <- Start(Def[int]{Name: "other", Init: func(*Ctx) (int, error) { return 0, nil }}) }()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), `gave it the identity of "me"`) {
			t.Errorf("Start = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Error("a thrall with a foreign name runs")
	}
}

// openWith is what a mailbox makes of a message.
func openWith(t *testing.T, identified bool, subject string, data []byte) (*letter, wire.Envelope, bool, string) {
	t.Helper()
	var log bytes.Buffer
	mb := newMailbox(mailboxLimits{max: 1, maxBytes: 1 << 20}, &mailboxStats{}, slog.New(slog.NewTextHandler(&log, nil)))
	mb.identified = identified
	l := &letter{mb: mb, msg: &nats.Msg{Subject: subject}, data: data}
	e, ok := l.open()
	return l, e, ok, log.String()
}

func TestAMessageStandsByItsSubject(t *testing.T) {
	subject := wire.CallFrom("app", "me", "b", "get")
	data := func(kind, op string) []byte {
		return mustJSON(wire.Envelope{V: 1, Kind: kind, Op: op, From: "somebody else"})
	}
	if l, e, ok, _ := openWith(t, true, subject, data("call", "get")); !ok || !l.caller.Is("b") || e.Op != "get" {
		t.Errorf("a proper call: %v from %v, %v", e, l.caller, ok)
	}
	for what, raw := range map[string][]byte{
		"another operation": data("call", "put"), "another kind": data("cast", "get"), "no kind": data("", "get"),
		"a PubAck": []byte(`{"stream":"s","seq":1}`),
	} {
		if l, _, ok, log := openWith(t, true, subject, raw); ok || l.caller.Known() || !strings.Contains(log, "message dropped") {
			t.Errorf("%s passed as a message of %v; log: %s", what, l.caller, log)
		}
	}
	if _, _, ok, _ := openWith(t, true, subject, []byte("x")); ok {
		t.Error("something that is no envelope passed")
	}
	if _, _, ok, _ := openWith(t, true, wire.Call("app", "me"), data("call", "get")); ok {
		t.Error("a message without a caller passed on a bus with identities")
	}
}

// With identities off a message is read as it always was, whatever it claims, and nobody is known.
func TestWithoutIdentitiesNobodyIsKnown(t *testing.T) {
	raw := mustJSON(wire.Envelope{V: 1, Kind: "cast", Op: "put", From: "b"})
	l, e, ok, _ := openWith(t, false, wire.Call("app", "me"), raw)
	if !ok || e.Op != "put" || l.verb() != "call" {
		t.Errorf("open = %v, %v, verb %q", e, ok, l.verb())
	}
	c := l.caller
	if c.Known() || c.Is("") || c.Is("b") || c.String() != "unknown" || c.scope("k") != "k" {
		t.Errorf("the caller without identities = %+v", c)
	}
}

// A name with dots in it was always possible, and the number of tokens must not be taken for a sign
// of an identified message.
func TestVerbOfASubject(t *testing.T) {
	plain, identified := &mailbox{}, &mailbox{identified: true}
	for subject, want := range map[string]string{
		wire.Call("app", "me"): "call", wire.Cast("app", "me"): "cast", wire.Info("app", "me"): "info", wire.Call("app", "a.b.c"): "call",
	} {
		if got := plain.verbOf(subject); got != want {
			t.Errorf("verbOf(%q) = %q, want %q", subject, got, want)
		}
	}
	for subject, want := range map[string]string{
		wire.CallFrom("app", "me", "b", "get"): "call", wire.CastFrom("app", "me", "b", "call"): "cast", wire.CallFrom("app", "me", "cast", "cast"): "call",
	} {
		if got := identified.verbOf(subject); got != want {
			t.Errorf("verbOf(%q) = %q, want %q", subject, got, want)
		}
	}
	for _, odd := range []string{"", "x", "a.b"} {
		if got := identified.verbOf(odd); got == "call" || got == "cast" {
			t.Errorf("verbOf(%q) = %q", odd, got)
		}
	}
}

func TestMayAnswerOnlyAnInboxOfTheSender(t *testing.T) {
	for reply, want := range map[string]bool{
		"": true, wire.IdentityInbox("b") + ".x": true,
		wire.IdentityInbox("c") + ".x": false, "_INBOX.x": false, wire.CallFrom("app", "m", "a", "x"): false,
	} {
		if got := mayAnswer(&nats.Msg{Subject: wire.CallFrom("app", "me", "b", "get"), Reply: reply}); got != want {
			t.Errorf("mayAnswer(%q) = %v", reply, got)
		}
	}
}
