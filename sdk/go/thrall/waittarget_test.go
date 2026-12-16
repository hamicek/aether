package thrall

// Tests of WithWaitForTarget over a real (embedded) bus. What they pin is the promise that makes the
// option safe: a call is sent again only when nobody received it, so a target that did receive it -
// and then timed out, refused or was overloaded - handles it exactly once. And a wait from a handler
// never outlives the caller of the message the handler is handling.

import (
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// subscribeLater makes a stub target come up on the bus after delay, answering every call with ok.
// It reports the requests it receives on the returned channel.
func subscribeLater(t *testing.T, nc *nats.Conn, app, name string, delay time.Duration) <-chan Envelope {
	t.Helper()
	seen := make(chan Envelope, 16)
	subscribed := make(chan *nats.Subscription, 1)
	timer := time.AfterFunc(delay, func() {
		sub, err := nc.Subscribe(CallSubject(app, name), func(m *nats.Msg) {
			var req Envelope
			if json.Unmarshal(m.Data, &req) != nil {
				return
			}
			seen <- req
			_ = m.Respond(mustJSON(OKReply(req, "up")))
		})
		if err != nil {
			t.Errorf("stub %s: subscribe: %v", name, err)
		}
		subscribed <- sub
	})
	t.Cleanup(func() {
		if timer.Stop() {
			return
		}
		if sub := <-subscribed; sub != nil {
			_ = sub.Unsubscribe()
		}
	})
	return seen
}

// waitNotices counts the OnWaitingForTarget notifications and checks they name the target.
type waitNotices struct {
	t      *testing.T
	target string
	count  atomic.Int32
}

func (n *waitNotices) option() SendOption {
	return OnWaitingForTarget(func(target string, waited time.Duration) {
		if target != n.target {
			n.t.Errorf("notified about %q, want %q", target, n.target)
		}
		if waited < 0 {
			n.t.Errorf("notified with a negative wait %v", waited)
		}
		n.count.Add(1)
	})
}

// TestWaitForTargetThatComesUpLater: a target that subscribes a second after the call is reached,
// and the caller is told it is waiting. The call that gets through carries the caller's trace.
func TestWaitForTargetThatComesUpLater(t *testing.T) {
	nc := clientConn(t)
	seen := subscribeLater(t, nc, "os", "registry", time.Second)
	notices := &waitNotices{t: t, target: "registry"}

	start := time.Now()
	got, err := CallInto[string](NewClient(nc, "os"), "registry", "lookup", nil, clientTimeout,
		WithWaitForTarget(3*time.Second), notices.option(), WithTrace("boot-1"))
	if err != nil {
		t.Fatalf("a call to a target that came up within the wait: %v", err)
	}
	if got != "up" {
		t.Fatalf("reply = %q, want up", got)
	}
	if waited := time.Since(start); waited < time.Second {
		t.Fatalf("the call returned after %v, before the target came up", waited)
	}
	if notices.count.Load() == 0 {
		t.Fatal("the caller was not told it was waiting for the target")
	}
	if req := nextRequest(t, seen); req.Trace != "boot-1" {
		t.Fatalf("the call that got through carries trace %q, want the caller's", req.Trace)
	}
}

// TestWaitForTargetThatComesUpInTheLastSecond: a target that subscribes after the last full pause
// is still reached, by the attempt made when the wait ends. Attempts at 0, 0.1, 0.3, 0.7 and 1.5 s
// miss it; the pause after 1.5 s is cut to end with the wait at 2 s, where it is found.
func TestWaitForTargetThatComesUpInTheLastSecond(t *testing.T) {
	nc := clientConn(t)
	subscribeLater(t, nc, "os", "registry", 1600*time.Millisecond)

	got, err := CallInto[string](NewClient(nc, "os"), "registry", "lookup", nil, clientTimeout, WithWaitForTarget(2*time.Second))
	if err != nil {
		t.Fatalf("a target that came up within the wait, after the last full pause: %v", err)
	}
	if got != "up" {
		t.Fatalf("reply = %q, want up", got)
	}
}

// timingSlack is what a timing assertion allows on top of the ideal: sleeps overrun, and a loaded
// CI runner overruns them more.
const timingSlack = 300 * time.Millisecond

// TestWaitForTargetThatNeverComesUp: once the wait is over the call fails exactly like one without
// the option, and it took about the wait - not less, and not a whole extra pause more.
func TestWaitForTargetThatNeverComesUp(t *testing.T) {
	nc := clientConn(t)
	const maxWait = 700 * time.Millisecond
	notices := &waitNotices{t: t, target: "ghost"}

	start := time.Now()
	_, err := NewClient(nc, "os").Call("ghost", "anything", nil, clientTimeout, WithWaitForTarget(maxWait), notices.option())
	waited := time.Since(start)
	if !errors.Is(err, nats.ErrNoResponders) {
		t.Fatalf("a target that never came up = %v, want ErrNoResponders", err)
	}
	if waited < maxWait || waited > maxWait+timingSlack {
		t.Fatalf("the call gave up after %v, want about %v", waited, maxWait)
	}
	if notices.count.Load() == 0 {
		t.Fatal("the caller was not told it was waiting for the target")
	}
}

// TestWaitForTargetDoesNotRetryATimeout: a target that received the call but did not answer in
// time is not sent it again - its handler runs once, and the caller gets the timeout of that one
// attempt, not a wait.
func TestWaitForTargetDoesNotRetryATimeout(t *testing.T) {
	nc := clientConn(t)
	var handled atomic.Int32
	sub, err := nc.Subscribe(CallSubject("os", "slow"), func(*nats.Msg) { handled.Add(1) })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	notices := &waitNotices{t: t, target: "slow"}

	const timeout = 200 * time.Millisecond
	start := time.Now()
	_, err = NewClient(nc, "os").Call("slow", "write", nil, timeout, WithWaitForTarget(3*time.Second), notices.option())
	waited := time.Since(start)
	if !errors.Is(err, nats.ErrTimeout) {
		t.Fatalf("a target that did not answer = %v, want ErrTimeout", err)
	}
	if waited > timeout+timingSlack {
		t.Fatalf("the call returned after %v, longer than its one attempt", waited)
	}
	// Let a retry, if one were sent, arrive before counting.
	time.Sleep(2 * waitFirstPause)
	if n := handled.Load(); n != 1 {
		t.Fatalf("the target received the call %d times, want once", n)
	}
	if notices.count.Load() != 0 {
		t.Fatal("a timeout is not waiting for the target, yet the caller was told so")
	}
}

// TestWaitForTargetDoesNotRetryAnErrorReply: a refusal and an overload are answers from a target
// that received the call; they come back at once, after one attempt.
func TestWaitForTargetDoesNotRetryAnErrorReply(t *testing.T) {
	nc := clientConn(t)
	seen := stubThrall(t, nc, "os", "account", func(req Envelope) Envelope {
		if req.Op == "flood" {
			return overloadedReply(req, 1, 1)
		}
		return ErrorReply(req, WireError{Type: ErrRefused, Code: "insufficient_funds", Message: "no"})
	})
	client := NewClient(nc, "os")

	for op, check := range map[string]func(*CallError) bool{
		"withdraw": (*CallError).Refused,
		"flood":    (*CallError).Overloaded,
	} {
		_, err := client.Call("account", op, nil, clientTimeout, WithWaitForTarget(3*time.Second))
		var ce *CallError
		if !errors.As(err, &ce) || !check(ce) {
			t.Fatalf("%s = %v, want the target's error reply", op, err)
		}
		nextRequest(t, seen)
		select {
		case req := <-seen:
			t.Fatalf("%s was sent again (%s) after the target answered", op, req.ID)
		case <-time.After(2 * waitFirstPause):
		}
	}
}

// TestWaitForTargetFromAHandlerEndsAtTheMessageDeadline: a handler waiting for a target that never
// comes up stops when its own caller gives up, not when its (much longer) wait would end.
func TestWaitForTargetFromAHandlerEndsAtTheMessageDeadline(t *testing.T) {
	eth := dispatchEther(t)
	type outcome struct {
		err    error
		waited time.Duration
	}
	relayed := make(chan outcome, 1)
	def := Def[int]{
		Init: func(*Ctx) (int, error) { return 0, nil },
		HandleCall: map[string]CallFn[int]{
			"relay": func(_ json.RawMessage, s int, ctx *Ctx) (any, int, error) {
				start := time.Now()
				_, err := ctx.Call("ghost", "anything", nil, clientTimeout, WithWaitForTarget(time.Minute))
				relayed <- outcome{err: err, waited: time.Since(start)}
				return nil, s, err
			},
		},
	}
	runThrall(t, eth, "os", "relay", func() error { return Start(def) })

	const callerTimeout = 500 * time.Millisecond
	// The relay's own caller gives up after callerTimeout; how that call ends does not matter here.
	_, _ = NewClient(eth.Conn(), "os").Call("relay", "relay", nil, callerTimeout)

	select {
	case got := <-relayed:
		if !errors.Is(got.err, nats.ErrNoResponders) {
			t.Fatalf("the handler's call = %v, want ErrNoResponders", got.err)
		}
		if got.waited > callerTimeout {
			t.Fatalf("the handler waited %v for its target, past the %v its caller waits", got.waited, callerTimeout)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the handler was still waiting for its target long after its caller gave up")
	}
}

// TestWaitForTargetFromAHandlerReachesATargetBeforeTheMessageDeadline: the deadline of the message
// being handled bounds the wait, it does not cancel it. A target that comes up well before that
// deadline is reached from the handler, as it would be from a client.
func TestWaitForTargetFromAHandlerReachesATargetBeforeTheMessageDeadline(t *testing.T) {
	eth := dispatchEther(t)
	def := Def[int]{
		Init: func(*Ctx) (int, error) { return 0, nil },
		HandleCall: map[string]CallFn[int]{
			"relay": func(_ json.RawMessage, s int, ctx *Ctx) (any, int, error) {
				got, err := CallInto[string](ctx, "registry", "lookup", nil, clientTimeout, WithWaitForTarget(time.Minute))
				return got, s, err
			},
		},
	}
	runThrall(t, eth, "os", "relay", func() error { return Start(def) })
	seen := subscribeLater(t, eth.Conn(), "os", "registry", 300*time.Millisecond)

	// The relay's caller waits 2 s: ample for the target that comes up after 300 ms.
	got, err := CallInto[string](NewClient(eth.Conn(), "os"), "relay", "relay", nil, 2*time.Second)
	if err != nil {
		t.Fatalf("a handler waiting for a target that came up before its message's deadline: %v", err)
	}
	if got != "up" {
		t.Fatalf("relayed reply = %q, want up", got)
	}
	nextRequest(t, seen)
}

// TestCallWithoutWaitFailsAtOnce: without the option a missing target is reported at once, as it
// always was, and a notification alone does not make the call wait.
func TestCallWithoutWaitFailsAtOnce(t *testing.T) {
	nc := clientConn(t)
	notices := &waitNotices{t: t, target: "ghost"}

	start := time.Now()
	_, err := NewClient(nc, "os").Call("ghost", "anything", nil, clientTimeout, notices.option())
	if !errors.Is(err, nats.ErrNoResponders) {
		t.Fatalf("a missing target = %v, want ErrNoResponders", err)
	}
	if waited := time.Since(start); waited >= waitFirstPause {
		t.Fatalf("a call without the option waited %v", waited)
	}
	if notices.count.Load() != 0 {
		t.Fatal("a call without the option told the caller it was waiting")
	}
}

// TestWaitForTargetPausesDoubleUpToASecond pins the rhythm of the attempts: the first pause is
// short, every next one doubles, none is longer than the ceiling - so a target that comes up late is
// still found within a second of it - and the last one is cut short to end with the wait, where the
// last attempt is made.
func TestWaitForTargetPausesDoubleUpToASecond(t *testing.T) {
	const wait = 2800 * time.Millisecond
	var attempts []time.Time
	_, err := callWaitingForTarget("ghost", sendOpts{waitForTarget: wait}, func() (json.RawMessage, error) {
		attempts = append(attempts, time.Now())
		return nil, nats.ErrNoResponders
	})
	if !errors.Is(err, nats.ErrNoResponders) {
		t.Fatalf("err = %v, want ErrNoResponders", err)
	}
	// Attempts at 0, 0.1, 0.3, 0.7, 1.5 and 2.5 s, then the last pause is cut to end with the wait.
	want := []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond, time.Second}
	if len(attempts) != len(want)+2 {
		t.Fatalf("%d attempts in %v, want %d (pauses %v, then one cut to the end of the wait)", len(attempts), wait, len(want)+2, want)
	}
	const slack = 150 * time.Millisecond // a sleep may overrun, never undershoot
	for i, pause := range want {
		if gap := attempts[i+1].Sub(attempts[i]); gap < pause || gap > pause+slack {
			t.Errorf("pause %d = %v, want %v", i+1, gap, pause)
		}
	}
	if last := attempts[len(attempts)-1].Sub(attempts[0]); last < wait-10*time.Millisecond || last > wait+slack {
		t.Errorf("the last attempt came %v after the first, want it when the wait ends (%v)", last, wait)
	}
}
