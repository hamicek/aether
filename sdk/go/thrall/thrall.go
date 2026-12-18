// Package thrall is the Go SDK for the ether (NATS): building thralls (genservers) and calling
// them.
//
// It mirrors the TS and Python SDKs: the same JSON envelope, the same subjects and the
// same GenServer semantics. A non-durable thrall reads call/cast/info from a single
// wildcard subscription; a durable thrall (AETHER_DURABLE=1) reads call/info over core,
// but cast from a durable JetStream consumer with ack (survives a crash). State is
// protected by a mutex = a serialized mailbox.
//
// The calling side needs no thrall: a Client is built from a bare NATS connection (client.go), and
// a handler's Ctx and the package-level Call are that same client. A call ends in a reply, a typed
// *CallError when the target answered with an error (a refusal carries a stable Code - see Refuse),
// or the NATS error when nobody answered. The wire contract itself is re-exported in wire.go.
package thrall

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/fencing"
	"github.com/hamicek/aether/internal/identity"
	"github.com/hamicek/aether/internal/lordlease"
	"github.com/hamicek/aether/internal/obs"
	"github.com/hamicek/aether/internal/singleton"
	"github.com/hamicek/aether/internal/wire"
)

// Ctx is passed to init and to every handler. WE DO NOT HIDE NATS BEHIND THE THRALL -
// a thrall has full access to JetStream, KV and its own subjects via Ctx.NATS.
//
// The Ctx passed to Init is the thrall's own and may be kept for its whole life, e.g. for a
// goroutine that Init starts: it belongs to no message, so a Call or Cast through it mints a fresh
// trace and a wait for a target (WithWaitForTarget) lasts as long as it was asked to. It may be used
// concurrently with the handlers. Set its fields (say, a Log with more attributes) only within Init:
// what Init leaves in them is what every handler gets.
//
// A handler gets a Ctx of its own for the one message it handles, and no later message changes it.
// Work that the handler leaves running may keep it to carry on the message's trace, but a wait for a
// target through it still ends at that message's deadline. Work that does not belong to the message
// uses the Ctx from Init, or a Client.
type Ctx struct {
	NATS *nats.Conn
	Name string
	App  string
	// Log is the thrall's structured logger, pre-tagged with app and name and configured
	// from the logging env the lord injected - handlers should log through it.
	Log *slog.Logger
	// Trace is the correlation id of the message being handled, empty on the Ctx from Init.
	// Ctx.Call/Ctx.Cast propagate it to downstream messages so one operation can be followed
	// across processes. Handlers may include it in their own logs.
	Trace string
	// MsgID is the id of the message being handled (the envelope's id), empty on the Ctx from
	// Init. Unlike Trace (which spans a whole operation), MsgID is unique per message, so a
	// handler can pass it as Append's dedup key to make a redelivered command idempotent - see
	// DedupKey and the command-key pattern in DESIGN.md.
	MsgID string
	// SingletonEpoch is this thrall's fencing epoch when it is a singleton (0 otherwise), constant
	// for the process lifetime. Singleton fencing only bounds LIVENESS overlap, not write access;
	// for strict single-writer against an external resource, send this epoch with every write and
	// have the resource reject a lower one - see the write-side fencing token pattern in DESIGN.md.
	SingletonEpoch uint64
	// deadline is the instant the sender of the message being handled stops waiting for it: the
	// deadline of a call, the zero time for anything else (a cast, a timer, an event, the Ctx from
	// Init). It bounds how long Ctx.Call may wait for a target to come up (WithWaitForTarget).
	deadline time.Time
	// caller is who sent the message being handled; see Caller.
	caller Identity
}

// forMessage returns the Ctx for the handler of one message: a copy of c carrying the message's
// trace (a fresh one when it has none), its id and its deadline. The copy is what keeps messages
// apart from each other and from the Ctx that Init may have kept.
func (c *Ctx) forMessage(trace, msgID string, deadline time.Time) *Ctx {
	m := *c
	m.Trace = orNewTrace(trace)
	m.MsgID = msgID
	m.deadline = deadline
	return &m
}

// singletonEpochFromEnv reads the fencing epoch the lord injected for a singleton thrall (0 for a
// non-singleton, which carries no fencing env). Exposed on Ctx.SingletonEpoch.
func singletonEpochFromEnv() uint64 {
	if cfg, ok := fencing.ConfigFromEnv("AETHER_SINGLETON_EPOCH", "AETHER_SINGLETON_KEY"); ok {
		return cfg.Epoch
	}
	return 0
}

// Handler shapes hold the GenServer semantics:
//
//	CallFn: (payload, state) -> (reply, new_state, err)
//	CastFn: (payload, state) -> (new_state, err)
type CallFn[S any] func(payload json.RawMessage, state S, ctx *Ctx) (reply any, next S, err error)
type CastFn[S any] func(payload json.RawMessage, state S, ctx *Ctx) (next S, err error)

// Def is the definition of a thrall with state of type S.
type Def[S any] struct {
	Name       string
	Init       func(ctx *Ctx) (S, error)
	HandleCall map[string]CallFn[S]
	HandleCast map[string]CastFn[S]
	Terminate  func(reason string, state S)
	// Idempotent turns on in-memory dedup of call/cast by idempotency key (Ctx.Call/Cast with
	// WithIdempotencyKey, else the envelope ID): a duplicate cast is skipped and a duplicate call
	// returns the first reply. In-memory only - it does not survive a restart. See AE-077.
	Idempotent bool
	// IdempotencyMax bounds the dedup cache (0 = a sensible default). Ignored unless Idempotent.
	IdempotencyMax int
	// Version is the thrall's self-declared build (e.g. "1.4.0"), reported to the lord in the
	// heartbeat's self-description and surfaced by `aether ps` / `aether describe`. It lives with
	// the code, so it answers "what actually runs on this node" - unlike a manifest, it cannot go
	// stale against the binary. Optional; empty means unversioned.
	Version string
}

// opNames returns the sorted keys of a handler map (the operations the thrall answers), or nil for
// an empty map so the describe field is omitted on the wire. Generic over the call/cast handler
// value types, which differ.
func opNames[V any](handlers map[string]V) []string {
	if len(handlers) == 0 {
		return nil
	}
	ops := make([]string, 0, len(handlers))
	for op := range handlers {
		ops = append(ops, op)
	}
	sort.Strings(ops)
	return ops
}

// connectOptions builds the NATS connect options for a thrall: its name plus, when
// the lord injected them, the TLS CA and nkey seed for a secured bus. Absent env =
// no option, so a thrall on an unsecured bus connects exactly as before.
//
// The client library reports a subscription that fell behind its pending limit (and
// started dropping messages) once per episode; it is logged here. How many messages it
// dropped is in the heartbeat's nats_dropped_total. Other asynchronous errors are left
// unreported, as they always were.
func connectOptions(name string, log *slog.Logger) ([]nats.Option, error) {
	opts := []nats.Option{nats.Name(name), nats.ErrorHandler(func(_ *nats.Conn, sub *nats.Subscription, err error) {
		if errors.Is(err, nats.ErrSlowConsumer) && sub != nil {
			log.Warn("nats client dropping messages: the subscription is past its pending limit", slog.String("subject", sub.Subject))
		}
	})}
	if ca := os.Getenv("AETHER_NATS_CA"); ca != "" {
		opts = append(opts, nats.RootCAs(ca))
	}
	own, err := identity.FromEnv()
	if err != nil {
		return nil, err
	}
	if own != nil {
		if injected := os.Getenv("AETHER_NAME"); name != injected {
			return nil, fmt.Errorf("the thrall calls itself %q but the lord gave it the identity of %q", name, injected)
		}
		return append(opts, own...), nil
	}
	if seed := os.Getenv("AETHER_NATS_NKEY_SEED"); seed != "" {
		opt, err := nats.NkeyOptionFromSeed(seed)
		if err != nil {
			return nil, fmt.Errorf("nkey seed %q: %w", seed, err)
		}
		opts = append(opts, opt)
	}
	return opts, nil
}

// Start connects the thrall to the ether and runs its lifecycle. It blocks until a
// controlled shutdown (ctl:drain), then calls Terminate and disconnects.
func Start[S any](def Def[S]) error {
	return run(def, dispatch{concurrency: serialized})
}

// serialized is the concurrency of a GenServer: one message at a time.
const serialized = 1

// dispatch is how a thrall's calls are run. Its zero-ish value - serialized, no failureReply - is
// the GenServer every thrall is; StartWeb is the only caller that asks for anything else.
type dispatch struct {
	// concurrency is how many call handlers may run at once. At serialized: one mailbox, one
	// handler at a time, each handler's returned state replacing the previous one. Above it -
	// reachable only through WebDef.Serve - calls leave the mailbox for a callPool, and the state
	// Init returned becomes a value shared by every handler that the runtime never replaces (a
	// handler's returned state is ignored, which is why the only public way in is a handler shape
	// that has none).
	concurrency int
	// failureReply, when set, is the payload a caller is answered with - as a successful reply -
	// when a call handler fails: it returned a plain error, or it panicked. The thrall then
	// survives a panic. Nil is the GenServer rule: a plain error is a handler_error reply and a
	// panic ends the process (see panic.go).
	failureReply func() any
}

// run is the lifecycle behind Start and StartWeb.
func run[S any](def Def[S], how dispatch) error {
	concurrency := how.concurrency
	url := os.Getenv("AETHER_NATS_URL")
	app := os.Getenv("AETHER_APP")
	envName := os.Getenv("AETHER_NAME")
	if url == "" || app == "" {
		return fmt.Errorf("missing AETHER_NATS_URL / AETHER_APP - a thrall is started via `aether up`")
	}
	name := def.Name
	if name == "" {
		name = envName
	}
	if def.Init == nil {
		return fmt.Errorf("thrall %q: Init is required", name)
	}
	durable := os.Getenv("AETHER_DURABLE") == "1"

	log := obs.NewLogger().With(slog.String("component", "thrall"), slog.String("app", app), slog.String("name", name))
	opts, err := connectOptions(name, log)
	if err != nil {
		return err
	}
	nc, err := nats.Connect(url, opts...)
	if err != nil {
		return err
	}
	processClient.Store(NewClient(nc, app))
	ctx := &Ctx{NATS: nc, Name: name, App: app, Log: log, SingletonEpoch: singletonEpochFromEnv()}

	state, err := def.Init(ctx)
	if err != nil {
		return err
	}
	// Every handler's Ctx is cut from this copy. ctx itself belongs to the thrall from here on: Init
	// may have kept it for a goroutine, so the SDK neither writes nor reads it any more.
	base := *ctx

	// Serialized handling: a mutex around every state change (call and cast). The mailbox in front
	// of it bounds what may wait for the mutex.
	var mu sync.Mutex
	stats := &mailboxStats{}
	mb := newMailbox(mailboxLimitsFromEnv(), stats, log)

	// The last handler failure, reported in the self-description. It has its own lock because the
	// heartbeat goroutine reads it while a handler writes it under the mailbox lock.
	lastErr := &lastError{}

	// The self-description attached to every heartbeat: the static ops/version plus the current
	// last error, read fresh per beat so a failure shows up on the next beat.
	staticDescribe := wire.ThrallDescribe{
		CallOps: opNames(def.HandleCall),
		CastOps: opNames(def.HandleCast),
		Version: def.Version,
	}
	if concurrency > serialized {
		staticDescribe.Concurrency = concurrency
	}
	describe := func() *wire.ThrallDescribe {
		d := staticDescribe
		d.LastError, d.LastErrorMs = lastErr.get()
		return &d
	}
	// dyingBreath publishes one final heartbeat carrying the last error and flushes it, so the lord
	// learns WHY a thrall escalated before it sees the process exit. Used only on the crash path.
	dyingBreath := func() {
		publishHeartbeat(nc, name, mb, describe)
		_ = nc.Flush()
	}

	// Turns away calls whose caller has stopped waiting, before their handler runs.
	gate := newDeadlineGate(stats, log)

	// Optional in-memory dedup by idempotency key. Accessed only under mu (the mailbox lock),
	// so it needs no lock of its own. Nil unless the thrall opts in.
	var dedup *dedupCache
	if def.Idempotent {
		dedup = newDedupCache(def.IdempotencyMax)
	}

	// answerFailedCall answers a call whose handler returned an error and reports whether it did:
	// false means the handler succeeded and the caller is still owed its reply. Shared by the
	// mailbox and the concurrent pool, so a failure means the same thing on both.
	answerFailedCall := func(e wire.Envelope, trace string, herr error, respond func(wire.Envelope)) bool {
		if herr == nil {
			return false
		}
		if esc, ok := asEscalate(herr); ok {
			// Reply the caller before we crash, so it learns of the restart instead of
			// hanging until timeout; flush so the reply leaves before the process exits.
			respond(errReply(e, wire.ErrEscalated, esc.Reason))
			lastErr.set("escalated: " + esc.Reason)
			dyingBreath() // let the lord record the reason before the process dies
			log.Error("handler escalated - self-terminating for restart", slog.String("op", e.Op), slog.String("reason", esc.Reason))
			exitProcess(1)
			return true
		}
		if ref, ok := asRefuse(herr); ok {
			// A refusal is the domain saying no, not the thrall failing: the caller gets the code,
			// the state stays as it was, and nothing is recorded as this thrall's last error.
			log.Debug("call refused", slog.String("op", e.Op), slog.String("code", ref.Code), slog.String("trace", trace))
			respond(refusedReply(e, ref))
			return true
		}
		lastErr.set("handler_error: " + herr.Error())
		if how.failureReply != nil {
			// A web thrall answers its own failures as HTTP: nobody downstream has to guess what
			// an error reply means, and the failure is on record here, with the request's trace.
			log.Error("handler failed", slog.String("op", e.Op), slog.String("trace", trace), slog.Any("err", herr))
			respond(okReply(e, how.failureReply()))
			return true
		}
		respond(errReply(e, wire.ErrHandler, herr.Error()))
		return true
	}

	// answerPanickedCall deals with a call handler that panicked (see panic.go for the rule).
	// A web thrall answers the one request and lives on; any other thrall tells the caller and
	// then crashes, the same way an escalation does.
	answerPanickedCall := func(e wire.Envelope, trace string, p *handlerPanic, respond func(wire.Envelope)) {
		lastErr.set(p.reason())
		if how.failureReply != nil {
			stats.panics.Add(1)
			logPanic(log, "handler panicked - the request is answered with a failure, the thrall carries on", e.Op, trace, p)
			respond(okReply(e, how.failureReply()))
			return
		}
		logPanic(log, "handler panicked - self-terminating for restart", e.Op, trace, p)
		respond(errReply(e, wire.ErrEscalated, p.reason()))
		dyingBreath() // flushes the reply too, and lets the lord record the reason
		exitProcess(exitPanic)
	}

	processCall := func(l *letter) {
		defer l.done()
		e, readable := l.open()
		if !readable {
			return
		}
		respond := replier(nc, l.msg, e, lastErr, log)
		mu.Lock()
		defer mu.Unlock()
		if gate.drop(e, respond) {
			return
		}
		stats.started()
		defer stats.end(l.received)
		ctx := base.forMessage(e.Trace, e.ID, callDeadline(e)).sentBy(l.caller)
		log.Debug("handling call", slog.String("op", e.Op), slog.String("trace", ctx.Trace))
		h, ok := def.HandleCall[e.Op]
		if !ok {
			respond(errReply(e, wire.ErrUnknownOp, "unknown call op: "+e.Op))
			return
		}
		dkey := ""
		if dedup != nil {
			dkey = l.caller.scope(dedupKey(e)) // empty (no idem and no ID) -> not deduped, never collide on ""
		}
		if dkey != "" {
			if cached, seen := dedup.get(dkey); seen {
				// A duplicate call: return the first reply instead of re-running the handler.
				respond(okReply(e, json.RawMessage(cached)))
				return
			}
		}
		var (
			reply any
			next  S
			herr  error
		)
		if p := guard(func() { reply, next, herr = h(e.Payload, state, ctx) }); p != nil {
			answerPanickedCall(e, ctx.Trace, p, respond)
			return
		}
		if answerFailedCall(e, ctx.Trace, herr, respond) {
			return
		}
		state = next
		if dkey != "" {
			dedup.put(dkey, mustMarshal(reply)) // cache only a successful reply
		}
		respond(okReply(e, reply))
	}

	// onCall is what an admitted call goes to: the serialized handling above, or - for a concurrent
	// web thrall - a pool that runs up to concurrency handlers at once over the state Init returned.
	// That state is captured here, before any message is read, and never reassigned, so the handlers
	// share it without the mailbox lock. Idempotency dedup belongs to the serialized handling and is
	// not consulted here (StartWeb never asks for it). Either way onCall owns the letter and sees
	// that it is done.
	onCall := processCall
	if concurrency > serialized {
		shared := state
		pool := newCallPool(concurrency, gate, stats)
		onCall = func(l *letter) {
			e, readable := l.open()
			if !readable {
				l.done()
				return
			}
			respond := replier(nc, l.msg, e, lastErr, log)
			pool.submit(l, e, respond, func() {
				ctx := base.forMessage(e.Trace, e.ID, callDeadline(e)).sentBy(l.caller)
				log.Debug("handling call", slog.String("op", e.Op), slog.String("trace", ctx.Trace))
				h, ok := def.HandleCall[e.Op]
				if !ok {
					respond(errReply(e, wire.ErrUnknownOp, "unknown call op: "+e.Op))
					return
				}
				var (
					reply any
					herr  error
				)
				if p := guard(func() { reply, _, herr = h(e.Payload, shared, ctx) }); p != nil {
					answerPanickedCall(e, ctx.Trace, p, respond)
					return
				}
				if answerFailedCall(e, ctx.Trace, herr, respond) {
					return
				}
				respond(okReply(e, reply))
			})
		}
	}

	// ackDurable acknowledges the source JetStream message (durable cast); it is nil for a
	// non-durable core cast, which needs no ack. On escalation the poison cast is acked before
	// the crash, so it is not redelivered into a loop after the restart.
	processCast := func(l *letter, ackDurable func()) {
		e, readable := l.open()
		if !readable {
			return
		}
		defer stats.end(l.received)
		mu.Lock()
		defer mu.Unlock()
		stats.started()
		ctx := base.forMessage(e.Trace, e.ID, time.Time{}).sentBy(l.caller) // nobody waits for a cast
		log.Debug("handling cast", slog.String("op", e.Op), slog.String("trace", ctx.Trace))
		h, ok := def.HandleCast[e.Op]
		if !ok {
			return
		}
		dkey := ""
		if dedup != nil {
			dkey = l.caller.scope(dedupKey(e)) // empty (no idem and no ID) -> not deduped, never collide on ""
		}
		if dkey != "" {
			if _, seen := dedup.get(dkey); seen {
				return // already processed; a durable cast is acked by the consume loop
			}
		}
		var (
			next S
			herr error
		)
		if p := guard(func() { next, herr = h(e.Payload, state, ctx) }); p != nil {
			// Nobody waits for a cast, so there is no one to answer; the thrall crashes as it
			// would have. The cast is deliberately not acked: a panic is a bug, not a decision
			// about this message, so a durable cast stays at-least-once and is redelivered (the
			// delivery ledger has recorded this start, so a cast that keeps panicking is given up).
			lastErr.set(p.reason())
			logPanic(log, "cast handler panicked - self-terminating for restart", e.Op, ctx.Trace, p)
			dyingBreath()
			exitProcess(exitPanic)
			return
		}
		if esc, ok := asEscalate(herr); ok {
			// Ack the poison cast before crashing so JetStream does not redeliver it into a
			// crash loop; a non-durable cast (ackDurable nil) is simply dropped, as it is today.
			if ackDurable != nil {
				ackDurable()
			}
			lastErr.set("escalated: " + esc.Reason)
			dyingBreath() // let the lord record the reason before the process dies
			log.Error("cast handler escalated - self-terminating for restart", slog.String("op", e.Op), slog.String("reason", esc.Reason))
			exitProcess(1)
			return
		}
		if ref, ok := asRefuse(herr); ok {
			// Nobody waits for a cast, so a refused one is only noted: it is a normal outcome, not
			// a failure, and the state stays as it was.
			log.Info("cast refused", slog.String("op", e.Op), slog.String("code", ref.Code), slog.String("reason", ref.Message))
			return
		}
		if herr != nil {
			lastErr.set("handler_error: " + herr.Error())
			log.Error("cast handler failed", slog.String("op", e.Op), slog.Any("err", herr))
			return
		}
		state = next
		if dkey != "" {
			dedup.put(dkey, nil) // mark processed only after success
		}
	}

	// The mailbox hands each admitted message over in arrival order. A call goes to onCall, which
	// owns it; a cast is handled right here, so the next message waits until it is done.
	deliver := func(l *letter) {
		if l.verb() == "call" {
			onCall(l)
			return
		}
		processCast(l, nil) // core cast: no ack
		l.done()
	}

	stop := make(chan struct{})
	stopped := false

	finishMailbox, err := listen(nc, app, name, durable, mb, deliver, processCast, log, stop)
	if err != nil {
		return err
	}

	// ctl: controlled shutdown from the lord (drain / shutdown)
	_, err = nc.Subscribe(wire.Ctl(name), func(m *nats.Msg) {
		var e wire.Envelope
		if json.Unmarshal(m.Data, &e) == nil && (e.Op == "drain" || e.Op == "shutdown") {
			if !stopped { // callbacks of a single subject are serialized -> no lock
				stopped = true
				close(stop)
			}
		}
	})
	if err != nil {
		return err
	}

	go heartbeat(nc, name, mb, describe, stop)

	if err := startFencingIfSingleton(nc, name, log, stop); err != nil {
		return err
	}
	if err := startLordLivenessFencing(nc, name, log, stop); err != nil {
		return err
	}

	<-stop
	// Drain: nothing new is admitted from here on. Everything the mailbox already admitted is
	// finished first - the handler in hand, the messages queued behind it, a pooled call running or
	// still waiting for a slot (which runs or expires by its deadline) - and only then is the thrall
	// terminated.
	finishMailbox()
	mu.Lock()
	final := state
	mu.Unlock()
	if def.Terminate != nil {
		def.Terminate("drain", final)
	}
	return closeConn(nc)
}

// drainFlushTimeout bounds how long a stopping thrall waits for its last replies to reach the bus.
const drainFlushTimeout = 2 * time.Second

// closeConn ends the thrall's connection after a drain. nats.Conn.Drain only starts the drain and
// returns, and the process exits right after Start does, so the replies of the handlers that were
// just waited for are flushed first: otherwise the last answer of a drained thrall can be lost
// with the process.
func closeConn(nc *nats.Conn) error {
	_ = nc.FlushTimeout(drainFlushTimeout)
	return nc.Drain()
}

// replier builds the function that answers the call carried by msg. A reply larger than one bus
// message cannot be sent at all; dropping it would leave the caller waiting out its timeout with
// nothing to go on, so it is told what happened instead.
func replier(nc *nats.Conn, msg *nats.Msg, e wire.Envelope, lastErr *lastError, log *slog.Logger) func(wire.Envelope) {
	return func(reply wire.Envelope) {
		data := mustJSON(reply)
		if err := msg.Respond(data); errors.Is(err, nats.ErrMaxPayload) {
			tooLarge := tooLargeReply(e, len(data), nc.MaxPayload())
			lastErr.set(wire.ErrReplyTooLarge + ": " + tooLarge.Error.Message)
			log.Error("reply too large for the bus", slog.String("op", e.Op), slog.String("trace", e.Trace),
				slog.Int("bytes", len(data)), slog.Int64("max_payload", nc.MaxPayload()))
			_ = msg.Respond(mustJSON(tooLarge))
		}
	}
}

// stopping reports whether the thrall has been told to stop.
func stopping(stop <-chan struct{}) bool {
	select {
	case <-stop:
		return true
	default:
		return false
	}
}

// verbLoop reads messages from a synchronous subscription and passes them to the handler
// (serialized - one message at a time), until stop arrives. It serves what stays outside the
// mailbox (a durable thrall's info subject); calls and casts go through the mailbox. A stop does not wait out the read
// in progress: the subscription is closed, which makes a blocked read return at once, so an idle
// thrall drains immediately. Messages the subscription still buffered are not handled; a message
// already taken is.
func verbLoop(sub *nats.Subscription, stop <-chan struct{}, handle func(*nats.Msg)) {
	returned := make(chan struct{})
	defer close(returned)
	go func() {
		select {
		case <-stop:
			_ = sub.Unsubscribe()
		case <-returned:
		}
	}()
	for {
		if stopping(stop) {
			return
		}
		msg, err := sub.NextMsg(verbPollInterval)
		if err == nats.ErrTimeout {
			continue
		}
		if err != nil {
			return // the subscription was closed: a stop, or the connection went away
		}
		handle(msg)
	}
}

// verbPollInterval is how long one read waits for a message. It no longer bounds how fast a stop
// is noticed (the stop closes the subscription); it only keeps the loop turning.
const verbPollInterval = 500 * time.Millisecond

// Durable consumer tuning. Fetching in batches amortizes the per-message server round-trip
// (a Fetch(1) loop pays one round-trip per cast, which caps drain throughput). The batch is
// processed and acked in arrival order, so FIFO holds in the happy path. A batch is never larger
// than the room left in the mailbox, and while any cast of it is unacknowledged the server is told
// every AckWait/3 that it is still being worked on, so neither a slow handler nor the casts waiting
// behind it outlast AckWait and get redelivered while they are still in hand. MaxAckPending
// (>= batch) bounds the in-flight unacked messages the server will hand out.
//
// AckWait and MaxAckPending are what a consumer this SDK creates is given; a consumer that already
// exists keeps its own configuration (see consumeDurableCast), and its actual AckWait is read back.
const (
	durableBatchSize     = 128
	durableFetchMaxWait  = 500 * time.Millisecond // one fetch; a stop cancels it sooner
	durableAckWait       = 30 * time.Second
	durableMaxAckPending = 512
	durableRetryPause    = time.Second // after a refused fetch, so that a lasting refusal does not spin
)

// consumeDurableCast reads casts from a durable JetStream consumer with explicit ack.
// While the thrall is down, casts accumulate in the stream (the lord created it) and are
// drained on its return. At-least-once -> handlers must be idempotent. A cast whose handler keeps
// taking the process down is given up as poison after max_deliver handler starts (deliveries.go).
//
// The consumer fetches only into the room the mailbox has: each cast of a batch is held in the
// mailbox from the moment it is fetched until processCast has handled it, so it counts toward the
// depth like a core message, and with the mailbox full nothing is fetched until a place frees up.
// A held cast is never refused, since the consumer has already taken it; the depth can pass the
// limit only by the core messages admitted while a batch was being fetched. The room is counted in
// bytes too, at the size of the largest cast of the previous batch (see mailbox.vacancy), so a
// backlog of large casts leaves the calls their room under the byte limit. Only the first batch,
// whose sizes are not known yet, and a batch of casts larger than the one before it can take the
// mailbox past its byte limit.
func consumeDurableCast(nc *nats.Conn, app, name string, log *slog.Logger, stop <-chan struct{}, mb *mailbox, processCast func(*letter, func())) {
	js, err := nc.JetStream()
	if err != nil {
		log.Error("jetstream unavailable", slog.Any("err", err))
		return
	}
	subject := castSubject(nc, app, name)
	sub, err := js.PullSubscribe(subject, name,
		nats.BindStream(wire.Stream(app, name)), nats.DeliverAll(),
		nats.AckWait(durableAckWait), nats.MaxAckPending(durableMaxAckPending))
	if err != nil {
		// A durable consumer created by an earlier SDK version already exists with a different
		// ack config, and nats.go refuses to reconcile it (it errors instead of updating). Attach
		// to it as-is: draining continues (the batched fetch still applies; only the consumer's
		// stored ack bounds keep their old values, which recreating the consumer would refresh).
		// This mirrors the TS SDK's attach-if-exists behavior; a fresh deployment never hits it.
		sub, err = js.PullSubscribe(subject, name,
			nats.BindStream(wire.Stream(app, name)), nats.DeliverAll())
		if err != nil {
			log.Error("durable consumer setup failed", slog.Any("err", err))
			return
		}
	}

	casts, err := newPuller(nc, wire.Stream(app, name), name)
	if err != nil {
		log.Error("durable consumer setup failed", slog.Any("err", err))
		return
	}
	defer casts.close()

	batch := durableBatch{ledger: openDeliveryLedger(js, app, name, maxDeliverFromEnv(), mb.stats, log)}
	stopReporting := batch.reportProgress(consumerAckWait(sub, log)/3, log)
	defer stopReporting()

	// A fetch in progress is abandoned the moment stop arrives, so an idle durable thrall drains
	// at once instead of waiting out the fetch.
	untilStop, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-stop:
			cancel()
		case <-untilStop.Done():
		}
	}()
	var largest int64 // the largest cast of the previous batch; 0 until a batch has been fetched
	for {
		if stopping(stop) {
			return
		}
		room, wake := mb.vacancy(durableBatchSize, largest)
		if room == 0 {
			// The mailbox is full: wait for a message to leave it rather than fetch casts it cannot
			// take. A drain closes the mailbox, which wakes this wait too; a closed mailbox takes
			// nothing more, so the consumer is done even if stop has not reached it yet.
			select {
			case <-stop:
				return
			case <-wake:
			}
			if mb.isClosed() {
				return
			}
			continue
		}
		fetch, done := context.WithTimeout(untilStop, durableFetchMaxWait)
		msgs, err := casts.fetch(fetch, room)
		done()
		if errors.Is(err, nats.ErrTimeout) || stopping(stop) {
			continue // no messages / stopping
		}
		if err != nil {
			log.Warn("fetching durable casts failed; retrying", slog.Any("err", err))
			select {
			case <-stop:
			case <-time.After(durableRetryPause):
			}
			continue
		}
		largest = largestCast(msgs)
		if !batch.handle(msgs, mb, stop, processCast) {
			return
		}
	}
}

// largestCast is the size of the largest cast in a fetched batch, as the mailbox accounts it.
func largestCast(msgs []*nats.Msg) int64 {
	var largest int64
	for _, m := range msgs {
		largest = max(largest, int64(len(m.Data)))
	}
	return largest
}

// consumerAckWait reads how long the server waits for a fetched cast to be acknowledged before it
// redelivers it. That is the consumer's own setting, which differs from durableAckWait when the
// consumer was created by an earlier SDK version or by hand; when it cannot be read, the default
// is assumed.
func consumerAckWait(sub *nats.Subscription, log *slog.Logger) time.Duration {
	ci, err := sub.ConsumerInfo()
	if err != nil {
		log.Warn("durable consumer info unavailable, assuming the default ack wait",
			slog.Duration("ack_wait", durableAckWait), slog.Any("err", err))
		return durableAckWait
	}
	if ci.Config.AckWait/3 <= 0 {
		return durableAckWait // unset (the server default) or too short to report within
	}
	return ci.Config.AckWait
}

// durableBatch is the batch of casts the durable consumer has fetched and is working through. Only
// the consumer's goroutine handles it; the progress reporter reads which of its casts are still
// unacknowledged, under mu.
type durableBatch struct {
	letters []*letter       // the casts' places in the mailbox, in delivery order; reused across batches
	ledger  *deliveryLedger // counts the handler starts of redelivered casts (see deliveries.go)

	mu      sync.Mutex
	unacked []*nats.Msg // fetched and not yet acknowledged, in delivery order
}

// handle holds every cast of a fetched batch in the mailbox, then hands them to processCast one at
// a time in delivery order, releasing each one's place and acknowledging it once its handler has
// finished. On escalation processCast acks (synchronously) before it crashes, so the poison cast
// is not redelivered.
//
// The delivery ledger has its say when a cast's turn comes, not when the batch is fetched: a
// redelivered cast is counted just before its handler starts, and a cast that has used up its
// handler starts is given up instead of handled. The count is cleared once the handler finishes,
// before the ack - on escalation too, as the process does not outlive that ack.
//
// A drain does not wait for the rest of the batch: with a backlog that is up to durableBatchSize
// handlers, far past the lord's grace period. The cast in hand is finished and acknowledged; the
// casts not yet handled only give up their places in the mailbox and stay unacknowledged, to be
// redelivered to the next process. It reports false when the consumer is to stop.
func (b *durableBatch) handle(msgs []*nats.Msg, mb *mailbox, stop <-chan struct{}, processCast func(*letter, func())) bool {
	b.letters = b.letters[:0]
	for _, m := range msgs {
		l, ok := mb.hold(m.Data)
		if !ok {
			// The drain closed the mailbox: the batch stays unacknowledged.
			b.release(0)
			return false
		}
		b.letters = append(b.letters, l)
	}
	b.track(msgs)

	for i, m := range msgs {
		if stopping(stop) {
			b.release(i)
			return false
		}
		l := b.letters[i]
		l.subject = m.Subject
		turn := b.ledger.begin(m)
		if turn.poison {
			b.acked(m) // no progress report may follow the termination
			b.ledger.giveUp(m, l.data, &turn)
			l.done()
			b.letters[i] = nil
			continue
		}
		processCast(l, func() { b.ledger.finish(&turn); b.acked(m); _ = m.AckSync() })
		l.done()
		b.letters[i] = nil
		b.ledger.finish(&turn)
		b.acked(m)
		_ = m.Ack() // only after the handler, in arrival order -> FIFO
	}
	b.track(nil)
	return true
}

// track sets the casts the progress reporter speaks for: a fetched batch, or none once it is over.
func (b *durableBatch) track(msgs []*nats.Msg) {
	b.mu.Lock()
	b.unacked = msgs
	b.mu.Unlock()
}

// acked takes m, the oldest cast still unacknowledged, off the batch before it is acknowledged, so
// no progress report for it can follow the ack. Casts are acknowledged in delivery order; an
// escalated cast, already taken off when it was acked before the crash, is not taken off twice.
func (b *durableBatch) acked(m *nats.Msg) {
	b.mu.Lock()
	if len(b.unacked) > 0 && b.unacked[0] == m {
		b.unacked = b.unacked[1:]
	}
	b.mu.Unlock()
}

// release gives up the places of the casts from index from on without handling or acknowledging
// them, and ends the batch for the progress reporter.
func (b *durableBatch) release(from int) {
	b.track(nil)
	for i := from; i < len(b.letters); i++ {
		b.letters[i].done()
		b.letters[i] = nil
	}
	b.letters = b.letters[:0]
}

// reportProgress starts telling the server, every interval, that the batch's unacknowledged casts -
// the one in its handler and those waiting their turn - are still being worked on, which restarts
// their AckWait. It runs until the returned stop is called, which returns once it has finished.
func (b *durableBatch) reportProgress(interval time.Duration, log *slog.Logger) (stop func()) {
	quit, finished := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(finished)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-quit:
				return
			case <-ticker.C:
				b.inProgress(log)
			}
		}
	}()
	return func() {
		close(quit)
		<-finished
	}
}

// inProgress reports every unacknowledged cast of the batch as still being worked on. It holds mu
// while it does, so a cast's report always reaches the server before its ack. A failure is only
// noted: the cast is then redelivered when its AckWait runs out, which at-least-once allows.
func (b *durableBatch) inProgress(log *slog.Logger) {
	b.mu.Lock()
	defer b.mu.Unlock()
	failed := 0
	var lastErr error
	for _, m := range b.unacked {
		if err := m.InProgress(); err != nil {
			failed++
			lastErr = err
		}
	}
	if failed > 0 {
		log.Debug("durable cast progress report failed", slog.Int("casts", failed), slog.Any("err", lastErr))
	}
}

// StartChild asks the lord to spawn a new thrall at runtime - a child not in the
// manifest (a driver per connection, a worker per request). The lord supervises it
// one_for_one, like a manifest child but outside any group strategy. Returns the
// child's name once its process has been started.
func (c *Ctx) StartChild(spec wire.SpawnSpec, timeout time.Duration) (string, error) {
	reply, err := c.lordControl(wire.OpSpawn, spec, timeout)
	if err != nil {
		return "", err
	}
	var out wire.SpawnReply
	if err := json.Unmarshal(reply, &out); err != nil {
		return "", err
	}
	return out.Name, nil
}

// StopChild asks the lord to drain and stop a dynamic child started via StartChild.
// Static (manifest) children cannot be stopped this way.
func (c *Ctx) StopChild(name string, timeout time.Duration) error {
	_, err := c.lordControl(wire.OpStop, wire.StopSpec{Name: name}, timeout)
	return err
}

// lordControl sends a spawn/stop request on the lord's control channel and returns the
// reply payload, or an error carrying the lord's refusal.
func (c *Ctx) lordControl(op string, payload any, timeout time.Duration) (json.RawMessage, error) {
	if err := identity.MaySpawn(c.NATS); err != nil {
		return nil, err
	}
	req := wire.Envelope{V: 1, ID: nats.NewInbox(), Kind: wire.KindCtl, Op: op, Payload: mustMarshal(payload), TS: time.Now().UnixMilli()}
	subject := wire.LordCtl()
	if caller := identity.Of(c.NATS); caller != "" {
		subject = wire.LordCtlFrom(caller)
	}
	msg, err := identity.Request(c.NATS, subject, mustJSON(req), timeout)
	if err != nil {
		return nil, err
	}
	var reply wire.Envelope
	if err := json.Unmarshal(msg.Data, &reply); err != nil {
		return nil, err
	}
	if reply.Status == wire.StatusError {
		return nil, callErrorFrom(reply.Error)
	}
	return reply.Payload, nil
}

// lastError holds the reason of a thrall's most recent handler failure. It has its own lock because
// the heartbeat goroutine reads it while a handler (under the mailbox lock) writes it.
type lastError struct {
	mu  sync.Mutex
	msg string
	ms  int64
}

func (e *lastError) set(msg string) {
	e.mu.Lock()
	e.msg, e.ms = msg, time.Now().UnixMilli()
	e.mu.Unlock()
}

func (e *lastError) get() (string, int64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.msg, e.ms
}

// publishHeartbeat sends one liveness beat carrying the thrall's metrics and self-description.
// Shared by the periodic loop and the crash-path dying breath. describe may return nil to attach none.
func publishHeartbeat(nc *nats.Conn, name string, metrics metricsSource, describe func() *wire.ThrallDescribe) {
	m := metrics.snapshot()
	m.Describe = describe()
	hb := wire.Envelope{V: 1, Kind: wire.KindHB, To: name, TS: time.Now().UnixMilli(),
		Payload: mustMarshal(m)}
	_ = nc.Publish(wire.Heartbeat(name), mustJSON(hb))
}

// heartbeat publishes the thrall's liveness beat at the lord-configured interval. describe returns
// the self-description to attach to each beat (a fresh value per tick, so a mutable field such as the
// last error is picked up as it changes); it may return nil to attach none.
func heartbeat(nc *nats.Conn, name string, metrics metricsSource, describe func() *wire.ThrallDescribe, stop <-chan struct{}) {
	tick := func() { publishHeartbeat(nc, name, metrics, describe) }
	tick()
	// Beat at the interval the lord injected (AETHER_HEARTBEAT_INTERVAL_MS); default 2s. The lord
	// derives its reaper threshold from the same value, so they never drift.
	t := time.NewTicker(obs.HeartbeatInterval())
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
			tick()
		}
	}
}

// startFencingIfSingleton starts the singleton fencing loop when the thrall is a singleton (the
// lord injected AETHER_SINGLETON_*); it is a no-op otherwise. Shared by Start and StartFSM. The loop
// itself lives in internal/fencing, shared with the edge subcommand (cmd/aether/edge.go).
func startFencingIfSingleton(nc *nats.Conn, name string, log *slog.Logger, stop <-chan struct{}) error {
	cfg, ok := fencing.ConfigFromEnv("AETHER_SINGLETON_EPOCH", "AETHER_SINGLETON_KEY")
	if !ok {
		return nil
	}
	mgr, err := singleton.Open(nc)
	if err != nil {
		return fmt.Errorf("singleton fencing: open lock bucket: %w", err)
	}
	verify := func() (bool, error) { return mgr.Verify(cfg.Key, cfg.Epoch) }
	go fencing.Loop("singleton fencing", verify, singleton.TTL/3, singleton.TTL, log, stop, fencing.ExitOnLost("singleton fencing", name, log))
	return nil
}

// startLordLivenessFencing starts the lord-liveness fencing loop for EVERY thrall the lord
// spawned (the lord injected AETHER_LORD_*); it is a no-op for a thrall started outside a lord.
// Unlike singleton fencing it is not conditional on scope: any thrall self-terminates when its
// lord is gone or was replaced, closing the "no thrall survives its lord" invariant for a lord
// crash (an external SIGKILL, where the process-group kill never runs). Shared by Start and StartFSM.
func startLordLivenessFencing(nc *nats.Conn, name string, log *slog.Logger, stop <-chan struct{}) error {
	cfg, ok := fencing.ConfigFromEnv("AETHER_LORD_EPOCH", "AETHER_LORD_KEY")
	if !ok {
		return nil
	}
	mgr, err := lordlease.Open(nc)
	if err != nil {
		return fmt.Errorf("lord-liveness fencing: open lease bucket: %w", err)
	}
	verify := func() (bool, error) { return mgr.Verify(cfg.Key, cfg.Epoch) }
	go fencing.Loop("lord-liveness fencing", verify, lordlease.TTL/3, lordlease.TTL, log, stop, fencing.ExitOnLost("lord-liveness fencing", name, log))
	return nil
}

func lastToken(subject string) string {
	for i := len(subject) - 1; i >= 0; i-- {
		if subject[i] == '.' {
			return subject[i+1:]
		}
	}
	return subject
}
