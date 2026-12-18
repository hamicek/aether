package thrall

// Tests of the deadline a handler's Ctx carries for the message it is handling. It is unexported:
// its only reader is Ctx.Call waiting for a target (WithWaitForTarget), which must never wait past
// the moment the caller of the message being handled gives up. So what these tests pin is that the
// Ctx carries the deadline of a call and that nothing else - a cast, a timer, an event - inherits
// the deadline of the call before it.

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/hamicek/aether/internal/wire"
)

// deadlineMs is how a test handler reports what its Ctx carries: the deadline in Unix
// milliseconds, or 0 for none.
func deadlineMs(ctx *Ctx) int64 {
	if ctx.deadline.IsZero() {
		return 0
	}
	return ctx.deadline.UnixMilli()
}

// deadlineDef answers "deadline" with the deadline of the call, and remembers in its state the
// deadline a cast saw, for "cast_deadline" to report.
func deadlineDef() Def[int64] {
	return Def[int64]{
		Init: func(*Ctx) (int64, error) { return -1, nil },
		HandleCall: map[string]CallFn[int64]{
			"deadline":      func(_ json.RawMessage, s int64, ctx *Ctx) (any, int64, error) { return deadlineMs(ctx), s, nil },
			"cast_deadline": func(_ json.RawMessage, s int64, _ *Ctx) (any, int64, error) { return s, s, nil },
		},
		HandleCast: map[string]CastFn[int64]{
			"observe": func(_ json.RawMessage, _ int64, ctx *Ctx) (int64, error) { return deadlineMs(ctx), nil },
		},
	}
}

// assertCallDeadline checks that a handler saw the deadline the Client stamped on a call sent at
// sent with the given timeout (millisecond precision, as on the wire).
func assertCallDeadline(t *testing.T, got int64, sent time.Time, timeout time.Duration) {
	t.Helper()
	earliest := sent.Add(timeout).UnixMilli()
	latest := time.Now().Add(timeout).UnixMilli()
	if got < earliest || got > latest {
		t.Fatalf("the handler saw deadline %d, want the call's own in [%d, %d]", got, earliest, latest)
	}
}

// TestCtxCarriesTheDeadlineOfACall: a GenServer handler sees the deadline of the call it handles,
// and a cast handled right after it sees none.
func TestCtxCarriesTheDeadlineOfACall(t *testing.T) {
	eth := dispatchEther(t)
	runThrall(t, eth, "ae", "clock", func() error { return Start(deadlineDef()) })
	client := NewClient(eth.Conn(), "ae")

	sent := time.Now()
	got, err := CallInto[int64](client, "clock", "deadline", nil, clientTimeout)
	if err != nil {
		t.Fatal(err)
	}
	assertCallDeadline(t, got, sent, clientTimeout)

	if err := client.Cast("clock", "observe", nil); err != nil {
		t.Fatal(err)
	}
	// One subscription, one mailbox: the call below is handled after the cast.
	castSaw, err := CallInto[int64](client, "clock", "cast_deadline", nil, clientTimeout)
	if err != nil {
		t.Fatal(err)
	}
	if castSaw != 0 {
		t.Fatalf("a cast after a call saw deadline %d: the call's deadline outlived its message", castSaw)
	}
}

// TestPooledCtxCarriesTheDeadlineOfACall: a concurrent web thrall cuts each request its own Ctx,
// and that Ctx carries the request's deadline too.
func TestPooledCtxCarriesTheDeadlineOfACall(t *testing.T) {
	eth := dispatchEther(t)
	runThrall(t, eth, "ae", "pooled", func() error { return run(deadlineDef(), dispatch{concurrency: 2}) })
	client := NewClient(eth.Conn(), "ae")

	sent := time.Now()
	got, err := CallInto[int64](client, "pooled", "deadline", nil, clientTimeout)
	if err != nil {
		t.Fatal(err)
	}
	assertCallDeadline(t, got, sent, clientTimeout)
}

// TestFSMCtxCarriesTheDeadlineOfACall: a state machine's call event carries its deadline; a cast
// (even one whose envelope says otherwise) and a timeout event that follow it carry none.
func TestFSMCtxCarriesTheDeadlineOfACall(t *testing.T) {
	var seen int64
	def := timeoutMachine(time.Hour) // long timeout: it never fires on its own during the test
	def.States["waiting"].On["ping"] = Reaction[int]{Fn: func(_ Event, d int, ctx *Ctx) (Outcome[int], error) {
		seen = deadlineMs(ctx)
		return Outcome[int]{Next: "waiting", Data: d}, nil
	}}
	def.States["waiting"].On["tick"] = Reaction[int]{Fn: func(_ Event, d int, ctx *Ctx) (Outcome[int], error) {
		seen = deadlineMs(ctx)
		return Outcome[int]{Next: "expired", Data: d}, nil
	}}
	r := newRunner(def)

	deadline := time.Now().Add(time.Minute).UnixMilli()
	r.dispatch(Event{Op: "ping", Kind: wire.KindCall}, "", func(wire.Envelope) {},
		wire.Envelope{V: 1, ID: "c-1", Kind: wire.KindCall, Op: "ping", Deadline: deadline}, time.Now())
	if seen != deadline {
		t.Fatalf("a call event saw deadline %d, want %d", seen, deadline)
	}

	r.dispatch(Event{Op: "ping", Kind: wire.KindCast}, "", nil,
		wire.Envelope{V: 1, ID: "c-2", Kind: wire.KindCast, Op: "ping", Deadline: deadline}, time.Now())
	if seen != 0 {
		t.Fatalf("a cast event saw deadline %d, want none", seen)
	}

	r.dispatch(Event{Op: "ping", Kind: wire.KindCall}, "", func(wire.Envelope) {},
		wire.Envelope{V: 1, ID: "c-3", Kind: wire.KindCall, Op: "ping", Deadline: deadline}, time.Now())
	r.dispatch(Event{Op: "tick", Kind: "timeout"}, "", nil, wire.Envelope{}, time.Now())
	if seen != 0 {
		t.Fatalf("a timeout event after a call saw deadline %d, want none", seen)
	}
}
