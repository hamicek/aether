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
	if waited < maxWait || waited > maxWait+waitFirstPause {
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
	if waited > timeout+waitFirstPause {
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
		if got.waited > callerTimeout+waitFirstPause {
			t.Fatalf("the handler waited %v for its target, past the %v its caller waits", got.waited, callerTimeout)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the handler was still waiting for its target long after its caller gave up")
	}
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
// short, every next one doubles, and none is longer than the ceiling - so a target that comes up
// late is still found within a second of it.
func TestWaitForTargetPausesDoubleUpToASecond(t *testing.T) {
	var attempts []time.Time
	_, err := callWaitingForTarget("ghost", sendOpts{waitForTarget: 2800 * time.Millisecond}, func() (json.RawMessage, error) {
		attempts = append(attempts, time.Now())
		return nil, nats.ErrNoResponders
	})
	if !errors.Is(err, nats.ErrNoResponders) {
		t.Fatalf("err = %v, want ErrNoResponders", err)
	}
	want := []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond, time.Second}
	if len(attempts) != len(want)+1 {
		t.Fatalf("%d attempts in 2.8 s, want %d (pauses %v)", len(attempts), len(want)+1, want)
	}
	const slack = 80 * time.Millisecond // a sleep may overrun, never undershoot
	for i, pause := range want {
		if gap := attempts[i+1].Sub(attempts[i]); gap < pause || gap > pause+slack {
			t.Errorf("pause %d = %v, want %v", i+1, gap, pause)
		}
	}
}
