package thrall

// Tests of the Ctx passed to Init, which a thrall may keep for work of its own (a goroutine Init
// starts). What they pin is that it belongs to no message: whatever the thrall is handling or has
// handled, a call through the kept Ctx waits as long as it was asked to and carries a trace of its
// own. And the other way round: the Ctx of a handler belongs to its message for good.

import (
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/ether"
	"github.com/hamicek/aether/internal/wire"
)

// ctxKeeper is a thrall that keeps the Ctx from its Init and lets the test run code in the handler of
// the op "work". There is one per kind of thrall that handles messages one at a time.
type ctxKeeper struct {
	kind string
	// start runs the thrall: onInit gets the Ctx from Init, onWork the Ctx of every "work" message.
	start func(onInit, onWork func(*Ctx)) error
	// verb is how "work" is sent: an event manager takes casts only.
	verb string
}

func ctxKeepers() []ctxKeeper {
	return []ctxKeeper{
		{kind: "GenServer call", verb: wire.KindCall, start: startKeeperGenServer},
		{kind: "GenServer cast", verb: wire.KindCast, start: startKeeperGenServer},
		{kind: "FSM", verb: wire.KindCall, start: func(onInit, onWork func(*Ctx)) error {
			return StartFSM(FSM[int]{
				Initial: "on",
				Init:    func(ctx *Ctx) (int, error) { onInit(ctx); return 0, nil },
				States: map[string]State[int]{"on": {On: map[string]Reaction[int]{
					"work": {Fn: func(_ Event, d int, ctx *Ctx) (Outcome[int], error) {
						onWork(ctx)
						return Outcome[int]{Data: d}, nil
					}},
				}}},
			})
		}},
		{kind: "gen_event", verb: wire.KindCast, start: func(onInit, onWork func(*Ctx)) error {
			return StartEvent(EventManager{Handlers: []Handler{{
				Name:        "keeper",
				Init:        func(ctx *Ctx) (any, error) { onInit(ctx); return nil, nil },
				HandleEvent: func(_ Event, s any, ctx *Ctx) (any, error) { onWork(ctx); return s, nil },
			}}})
		}},
	}
}

func startKeeperGenServer(onInit, onWork func(*Ctx)) error {
	return Start(Def[int]{
		Init: func(ctx *Ctx) (int, error) { onInit(ctx); return 0, nil },
		HandleCall: map[string]CallFn[int]{
			"work": func(_ json.RawMessage, s int, ctx *Ctx) (any, int, error) { onWork(ctx); return nil, s, nil },
		},
		HandleCast: map[string]CastFn[int]{
			"work": func(_ json.RawMessage, s int, ctx *Ctx) (int, error) { onWork(ctx); return s, nil },
		},
	})
}

// keeperRun is a running ctxKeeper.
type keeperRun struct {
	t       *testing.T
	keeper  ctxKeeper
	eth     *ether.Ether
	initCtx *Ctx
}

// run starts the keeper as the thrall "keeper" of the app "ae".
func (k ctxKeeper) run(t *testing.T, onWork func(*Ctx)) keeperRun {
	t.Helper()
	eth := dispatchEther(t)
	kept := make(chan *Ctx, 1)
	runThrall(t, eth, "ae", "keeper", func() error {
		return k.start(func(ctx *Ctx) { kept <- ctx }, onWork)
	})
	return keeperRun{t: t, keeper: k, eth: eth, initCtx: <-kept}
}

// work sends one "work" message with the given trace. A call is given timeout to be answered.
func (r keeperRun) work(trace string, timeout time.Duration) {
	r.t.Helper()
	if err := r.send(trace, timeout); err != nil {
		r.t.Fatalf("send work: %v", err)
	}
}

// send is work for a goroutine, which may not end the test.
func (r keeperRun) send(trace string, timeout time.Duration) error {
	client := NewClient(r.eth.Conn(), "ae")
	if r.keeper.verb == wire.KindCall {
		_, err := client.Call("keeper", "work", nil, timeout, WithTrace(trace))
		return err
	}
	return client.Cast("keeper", "work", nil, WithTrace(trace))
}

// next takes one value from a channel a handler or a stub fills.
func next[V any](t *testing.T, from <-chan V, what string) V {
	t.Helper()
	select {
	case v := <-from:
		return v
	case <-time.After(clientTimeout):
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
	}
}

// castsTo records the casts sent to a thrall that does not run.
func castsTo(t *testing.T, nc *nats.Conn, app, name string) <-chan Envelope {
	t.Helper()
	seen := make(chan Envelope, 1024)
	sub, err := nc.Subscribe(wire.Cast(app, name), func(m *nats.Msg) {
		var e Envelope
		if err := json.Unmarshal(m.Data, &e); err != nil {
			t.Errorf("cast to %s: %v", name, err)
			return
		}
		seen <- e
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	return seen
}

// TestInitCtxWaitsForATargetInFull: a call the thrall has handled, long past its deadline, does not
// shorten a wait for a target through the Ctx from Init. Only calls have a deadline.
func TestInitCtxWaitsForATargetInFull(t *testing.T) {
	for _, k := range ctxKeepers() {
		if k.verb != wire.KindCall {
			continue
		}
		t.Run(k.kind, func(t *testing.T) {
			handled := make(chan struct{}, 1)
			r := k.run(t, func(*Ctx) { handled <- struct{}{} })
			const callTimeout = 300 * time.Millisecond
			r.work("t-work", callTimeout)
			next(t, handled, "the message to be handled")
			time.Sleep(callTimeout) // its deadline is over for certain

			const wait = time.Second
			start := time.Now()
			_, err := r.initCtx.Call("ghost", "anything", nil, clientTimeout, WithWaitForTarget(wait))
			waited := time.Since(start)
			if !errors.Is(err, nats.ErrNoResponders) {
				t.Fatalf("call = %v, want ErrNoResponders", err)
			}
			if waited < wait {
				t.Fatalf("waited %v for the target, want the full %v", waited, wait)
			}
		})
	}
}

// TestInitCtxCarriesNoMessage: while a handler runs, the Ctx from Init carries nothing of its
// message, and every cast through it starts a trace of its own.
func TestInitCtxCarriesNoMessage(t *testing.T) {
	for _, k := range ctxKeepers() {
		t.Run(k.kind, func(t *testing.T) {
			handling, carryOn := make(chan struct{}, 1), make(chan struct{})
			r := k.run(t, func(*Ctx) { handling <- struct{}{}; <-carryOn })
			release := sync.OnceFunc(func() { close(carryOn) })
			defer release() // a failed test must not leave the handler, and so the drain, hanging
			casts := castsTo(t, r.eth.Conn(), "ae", "sink")

			sent := make(chan error, 1)
			go func() { sent <- r.send("t-work", clientTimeout) }()
			next(t, handling, "the handler to start")

			if c := r.initCtx; c.Trace != "" || c.MsgID != "" || !c.deadline.IsZero() {
				t.Errorf("the Ctx from Init carries trace %q, id %q, deadline %v of the message being handled", c.Trace, c.MsgID, c.deadline)
			}
			var traces []string
			for range 2 {
				if err := r.initCtx.Cast("sink", "note", nil); err != nil {
					t.Errorf("cast: %v", err)
				}
				traces = append(traces, next(t, casts, "the cast").Trace)
			}
			release()
			if err := <-sent; err != nil {
				t.Errorf("send work: %v", err)
			}
			if traces[0] == "" || traces[0] == "t-work" || traces[1] == "t-work" || traces[0] == traces[1] {
				t.Errorf("casts through the Ctx from Init carry traces %q, want a fresh one each", traces)
			}
		})
	}
}

// TestHandlerCtxStaysWithItsMessage: the Ctx a handler got still describes its own message after the
// thrall has handled another, so work the handler left running keeps its trace.
func TestHandlerCtxStaysWithItsMessage(t *testing.T) {
	for _, k := range ctxKeepers() {
		t.Run(k.kind, func(t *testing.T) {
			got := make(chan *Ctx, 2)
			r := k.run(t, func(ctx *Ctx) { got <- ctx })
			casts := castsTo(t, r.eth.Conn(), "ae", "sink")

			r.work("t-first", clientTimeout)
			first := next(t, got, "the first message")
			id, deadline := first.MsgID, first.deadline
			r.work("t-second", clientTimeout)
			second := next(t, got, "the second message")

			if first.Trace != "t-first" || first.MsgID != id || !first.deadline.Equal(deadline) {
				t.Errorf("the first handler's Ctx now carries trace %q, id %q, deadline %v, want t-first, %q, %v",
					first.Trace, first.MsgID, first.deadline, id, deadline)
			}
			if second.Trace != "t-second" {
				t.Errorf("the second handler's Ctx carries trace %q, want t-second", second.Trace)
			}
			if err := first.Cast("sink", "note", nil); err != nil {
				t.Fatal(err)
			}
			if trace := next(t, casts, "the cast").Trace; trace != "t-first" {
				t.Errorf("a cast through the first handler's Ctx carries trace %q, want t-first", trace)
			}
		})
	}
}

// TestInitCtxIsSafeBesideTheHandlers: a goroutine uses the Ctx from Init while the thrall handles
// messages. Under -race this proves the SDK does not touch that Ctx; without it, that no message's
// trace leaks into what the goroutine sends.
func TestInitCtxIsSafeBesideTheHandlers(t *testing.T) {
	for _, k := range ctxKeepers() {
		t.Run(k.kind, func(t *testing.T) {
			const messages = 100
			handled := make(chan struct{}, messages)
			r := k.run(t, func(*Ctx) { handled <- struct{}{} })
			casts := castsTo(t, r.eth.Conn(), "ae", "sink")

			background := make(chan error, 1)
			go func() {
				for range messages {
					if err := r.initCtx.Cast("sink", "note", nil); err != nil {
						background <- err
						return
					}
				}
				background <- nil
			}()
			for range messages {
				r.work("t-work", clientTimeout)
			}
			if err := next(t, background, "the goroutine to finish"); err != nil {
				t.Fatal(err)
			}
			for range messages {
				next(t, handled, "every message to be handled")
				if trace := next(t, casts, "every cast").Trace; trace == "t-work" {
					t.Fatal("a cast of the goroutine carries the trace of a message the thrall handled")
				}
			}
		})
	}
}

// TestHandlersGetWhatInitLeftInItsCtx: a logger that Init tags with more attributes is the one the
// handlers log through.
func TestHandlersGetWhatInitLeftInItsCtx(t *testing.T) {
	for _, k := range ctxKeepers() {
		t.Run(k.kind, func(t *testing.T) {
			var logged strings.Builder
			tagged := slog.New(slog.NewTextHandler(&logged, nil)).With("site", "north")
			start := k.start
			k.start = func(onInit, onWork func(*Ctx)) error {
				return start(func(ctx *Ctx) { ctx.Log = tagged; onInit(ctx) }, onWork)
			}
			handled := make(chan struct{}, 1)
			r := k.run(t, func(ctx *Ctx) { ctx.Log.Info("working"); handled <- struct{}{} })
			r.work("t-work", clientTimeout)
			next(t, handled, "the message to be handled")
			if !strings.Contains(logged.String(), "site=north") {
				t.Errorf("the handler logged %q, want it to go through the logger Init set", logged.String())
			}
		})
	}
}
