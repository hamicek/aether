//go:build !windows

package thrall

// Cross-language round trips: the same refusal and the same deadline drop, with every pairing of
// the Go, TypeScript and Python SDKs on the two sides of a call. The Go peer runs in this process;
// the TS and Python peers (testdata/crosslang) run as real processes on the same embedded ether.
// A peer is put on the calling side through its "relay" op, which makes the call itself and reports
// what its SDK surfaced.
//
// The test needs bun (with the workspace installed) and a python that can import nats; without
// them it is skipped, unless AETHER_CROSSLANG=require - which the cross-language CI job sets, so a
// missing tool there is a failure rather than a silently skipped proof.

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/ether"
	"github.com/hamicek/aether/internal/obs"
	"github.com/hamicek/aether/internal/wire"
)

const (
	crossLangApp     = "xl"
	crossLangTimeout = 5 * time.Second
)

// crossLangTools locates what the foreign peers need, or skips (fails, when required) the test.
func crossLangTools(t *testing.T) (bun string, python []string, peers string) {
	t.Helper()
	missing := func(what string) {
		if os.Getenv("AETHER_CROSSLANG") == "require" {
			t.Fatalf("cross-language test required but %s", what)
		}
		t.Skipf("cross-language test skipped: %s", what)
	}

	repo, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	peers = filepath.Join(repo, "testdata", "crosslang")

	bun, err = exec.LookPath("bun")
	if err != nil {
		missing("bun is not on PATH")
	}
	if _, err := os.Stat(filepath.Join(repo, "node_modules", "nats")); err != nil {
		if _, err := os.Stat(filepath.Join(repo, "sdk", "ts", "node_modules", "nats")); err != nil {
			missing("the TS workspace is not installed (run `bun install`)")
		}
	}

	python = pythonWithNATS()
	if python == nil {
		missing("no python that can import nats (pip install nats-py, or install uv)")
	}
	return bun, python, peers
}

// pythonWithNATS returns the command that runs a python able to import the nats client:
// AETHER_TEST_PYTHON when set, a python on PATH that has it, or uv providing it on the fly.
func pythonWithNATS() []string {
	if v := strings.Fields(os.Getenv("AETHER_TEST_PYTHON")); len(v) > 0 {
		return v
	}
	for _, bin := range []string{"python3", "python"} {
		if exec.Command(bin, "-c", "import nats").Run() == nil {
			return []string{bin}
		}
	}
	if _, err := exec.LookPath("uv"); err == nil {
		return []string{"uv", "run", "--quiet", "--with", "nats-py", "python"}
	}
	return nil
}

// syncBuffer collects a peer process's stderr for the failure message.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// startForeignPeer runs a TS or Python peer as the lord would - identity and limits through the
// environment, env on top of what this process has - and returns once it answers on its call
// subject. It is drained on cleanup, and its process group is killed if it does not exit.
func startForeignPeer(t *testing.T, eth *ether.Ether, name string, env []string, command ...string) {
	t.Helper()
	cmd := exec.Command(command[0], command[1:]...)
	cmd.Env = append(os.Environ(),
		"AETHER_NATS_URL="+eth.URL(), "AETHER_APP="+crossLangApp, "AETHER_NAME="+name, "AETHER_LOG_LEVEL=error")
	cmd.Env = append(cmd.Env, env...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true} // so a wrapper (uv) and its child die together
	stderr := &syncBuffer{}
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start peer %s: %v", name, err)
	}
	exited := make(chan struct{})
	go func() { _ = cmd.Wait(); close(exited) }()
	t.Cleanup(func() {
		drain, _ := json.Marshal(wire.Envelope{V: 1, Kind: wire.KindCtl, Op: "drain"})
		_ = eth.Conn().Publish(wire.Ctl(name), drain)
		_ = eth.Conn().Flush()
		select {
		case <-exited:
		case <-time.After(3 * time.Second):
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			<-exited
		}
	})

	probe := NewClient(eth.Conn(), crossLangApp)
	deadline := time.Now().Add(30 * time.Second)
	for {
		if _, err := probe.Call(name, "balance", nil, 300*time.Millisecond); err == nil {
			return
		}
		select {
		case <-exited:
			t.Fatalf("peer %s exited before it became ready:\n%s", name, stderr.String())
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("peer %s did not become ready:\n%s", name, stderr.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

type peerState struct {
	Balance int
	Writes  int
	Ticks   int
}

// tickCount is the reply of the peers' "ticks" op.
type tickCount struct {
	Ticks int `json:"ticks"`
}

// goPeerDef is the Go flavour of the cross-language peer: the same operations and the same words
// as testdata/crosslang/peer.ts and peer.py, as far as the tests use them. The test itself is the
// Go caller, so the Go peer relays only to be held (see holdPeer).
func goPeerDef() Def[peerState] {
	return Def[peerState]{
		Init: func(*Ctx) (peerState, error) { return peerState{Balance: 3}, nil },
		HandleCall: map[string]CallFn[peerState]{
			"balance": func(_ json.RawMessage, s peerState, _ *Ctx) (any, peerState, error) { return s.Balance, s, nil },
			"withdraw": func(p json.RawMessage, s peerState, _ *Ctx) (any, peerState, error) {
				var req withdrawRequest
				if err := json.Unmarshal(p, &req); err != nil {
					return nil, s, err
				}
				if req.Amount > s.Balance {
					return nil, s, Refusef("insufficient_funds", "the balance is %d, the withdrawal %d", s.Balance, req.Amount)
				}
				s.Balance -= req.Amount
				return s.Balance, s, nil
			},
			"broken": func(_ json.RawMessage, s peerState, _ *Ctx) (any, peerState, error) {
				return nil, s, errors.New("disk on fire")
			},
			"write": func(_ json.RawMessage, s peerState, _ *Ctx) (any, peerState, error) {
				s.Writes++
				return s.Writes, s, nil
			},
			"writes": func(_ json.RawMessage, s peerState, _ *Ctx) (any, peerState, error) { return s.Writes, s, nil },
			"ticks": func(_ json.RawMessage, s peerState, _ *Ctx) (any, peerState, error) {
				return tickCount{Ticks: s.Ticks}, s, nil
			},
			"relay": func(p json.RawMessage, s peerState, ctx *Ctx) (any, peerState, error) {
				var r relayRequest
				if err := json.Unmarshal(p, &r); err != nil {
					return nil, s, err
				}
				timeout := 2 * time.Second
				if r.TimeoutMs > 0 {
					timeout = time.Duration(r.TimeoutMs) * time.Millisecond
				}
				payload, err := ctx.Call(r.Target, r.Op, r.Payload, timeout, InApp(r.App))
				return relayOutcome(payload, err), s, nil
			},
		},
		HandleCast: map[string]CastFn[peerState]{
			"tick": func(_ json.RawMessage, s peerState, _ *Ctx) (peerState, error) {
				s.Ticks++
				return s, nil
			},
		},
	}
}

// relayRequest asks a peer to make a call itself; relayReply is what its SDK surfaced.
type relayRequest struct {
	App       string `json:"app"`
	Target    string `json:"target"`
	Op        string `json:"op"`
	Payload   any    `json:"payload,omitempty"`
	TimeoutMs int    `json:"timeout_ms,omitempty"`
}

type relayReply struct {
	OK         bool            `json:"ok"`
	Payload    json.RawMessage `json:"payload,omitempty"`
	Typed      bool            `json:"typed,omitempty"` // the SDK raised its typed call error
	Type       string          `json:"type,omitempty"`
	Code       string          `json:"code,omitempty"`
	Message    string          `json:"message,omitempty"`
	Retryable  bool            `json:"retryable,omitempty"`
	Overloaded bool            `json:"overloaded,omitempty"` // the SDK's own overload check said so
	Text       string          `json:"text,omitempty"`
}

// relayOutcome is what the Go SDK surfaced for a call, in the words a relay reports it.
func relayOutcome(payload json.RawMessage, err error) relayReply {
	if err == nil {
		return relayReply{OK: true, Payload: payload}
	}
	out := relayReply{Text: err.Error(), Overloaded: IsOverloaded(err)}
	var ce *CallError
	if errors.As(err, &ce) {
		out.Typed, out.Type, out.Code, out.Message, out.Retryable = true, ce.Type, ce.Code, ce.Message, ce.Retryable
	}
	return out
}

// callOutcome is one call as its caller's SDK saw it, whichever language the caller is.
type callOutcome struct {
	ok         bool
	typed      bool
	errType    string
	code       string
	message    string
	retryable  bool
	overloaded bool
	text       string
}

func (r relayReply) outcome() callOutcome {
	return callOutcome{ok: r.OK, typed: r.Typed, errType: r.Type, code: r.Code, message: r.Message,
		retryable: r.Retryable, overloaded: r.Overloaded, text: r.Text}
}

// callFrom makes the call from the given caller: directly for Go, through the peer's relay
// otherwise.
func callFrom(t *testing.T, client *Client, caller, target, op string, payload any) callOutcome {
	t.Helper()
	if caller == "go" {
		reply, err := client.Call(target, op, payload, crossLangTimeout)
		return relayOutcome(reply, err).outcome()
	}
	reply, err := CallInto[relayReply](client, caller, "relay",
		relayRequest{App: crossLangApp, Target: target, Op: op, Payload: payload, TimeoutMs: 3000}, crossLangTimeout)
	if err != nil {
		t.Fatalf("relay through %s to %s/%s: %v", caller, target, op, err)
	}
	return reply.outcome()
}

func TestCrossLanguageRefusalAndDeadline(t *testing.T) {
	bun, python, peers := crossLangTools(t)
	eth := dispatchEther(t)
	nc := eth.Conn()
	client := NewClient(nc, crossLangApp)

	runThrall(t, eth, crossLangApp, "go", func() error { return Start(goPeerDef()) })
	startForeignPeer(t, eth, "ts", nil, bun, filepath.Join(peers, "peer.ts"))
	startForeignPeer(t, eth, "py", nil, append(python, filepath.Join(peers, "peer.py"))...)
	languages := []string{"go", "ts", "py"}
	// A foreign peer cannot be its own callee: while it handles the relay its mailbox is busy, so
	// the call it makes to itself would only be reached after timing out. TS-to-TS and
	// Python-to-Python are covered by each SDK's own end-to-end test instead.
	selfCall := func(caller, callee string) bool { return caller == callee && caller != "go" }

	// A refusal made by any SDK reads as a typed refusal in any SDK: same type, code and message,
	// and the same "<type>: <message>" text a plain error handler would see.
	for _, callee := range languages {
		for _, caller := range languages {
			if selfCall(caller, callee) {
				continue
			}
			t.Run("refusal "+caller+" calls "+callee, func(t *testing.T) {
				got := callFrom(t, client, caller, callee, "withdraw", withdrawRequest{Amount: 5})
				want := callOutcome{typed: true, errType: wire.ErrRefused, code: "insufficient_funds",
					message: "the balance is 3, the withdrawal 5", text: "refused: the balance is 3, the withdrawal 5"}
				if got != want {
					t.Fatalf("refusal as seen by %s:\n got %+v\nwant %+v", caller, got, want)
				}
			})
		}
	}

	// The control: an ordinary handler failure is a typed error in every SDK, but never a refusal.
	for _, callee := range languages {
		for _, caller := range languages {
			if selfCall(caller, callee) {
				continue
			}
			t.Run("failure "+caller+" calls "+callee, func(t *testing.T) {
				got := callFrom(t, client, caller, callee, "broken", nil)
				if got.ok || !got.typed || got.errType != wire.ErrHandler || got.code != "" {
					t.Fatalf("handler failure as seen by %s: %+v", caller, got)
				}
				if !strings.Contains(got.message, "disk on fire") {
					t.Fatalf("failure message = %q", got.message)
				}
			})
		}
	}

	// Refusals and failures left every peer's state alone.
	for _, peer := range languages {
		if got, err := CallInto[int](client, peer, "balance", nil, crossLangTimeout); err != nil || got != 3 {
			t.Fatalf("%s balance after the refusals = %d, %v; want 3", peer, got, err)
		}
	}

	// Every SDK's caller stamps the deadline the same way: its send time plus its timeout.
	seen := stubThrall(t, nc, crossLangApp, "probe", func(req Envelope) Envelope { return OKReply(req, "seen") })
	for _, caller := range languages {
		t.Run("deadline stamped by "+caller, func(t *testing.T) {
			var timeout int64 = crossLangTimeout.Milliseconds()
			if caller != "go" {
				timeout = 3000 // the relay's timeout_ms
			}
			if got := callFrom(t, client, caller, "probe", "ping", nil); !got.ok {
				t.Fatalf("probe call from %s failed: %+v", caller, got)
			}
			req := nextRequest(t, seen)
			if req.Deadline == 0 || req.Deadline != req.TS+timeout {
				t.Fatalf("%s stamped deadline %d with ts %d, want ts + %d", caller, req.Deadline, req.TS, timeout)
			}
			if req.Trace == "" {
				t.Fatalf("%s sent a call without a trace", caller)
			}
		})
	}

	// Every SDK's thrall drops a call that arrives past its deadline: it answers with the same
	// retryable error and does not run the handler. An envelope without a deadline still runs.
	for _, callee := range languages {
		t.Run("deadline honoured by "+callee, func(t *testing.T) {
			write := func(deadline int64) wire.Envelope {
				return rawCall(t, nc, crossLangApp, wire.Envelope{V: 1, ID: nats.NewInbox(), Kind: wire.KindCall, To: callee,
					Op: "write", Payload: json.RawMessage(`{}`), TS: time.Now().UnixMilli(), Deadline: deadline})
			}
			expired := write(time.Now().Add(-5 * time.Second).UnixMilli())
			if expired.Status != wire.StatusError || expired.Error == nil ||
				expired.Error.Type != wire.ErrDeadlineExceeded || !expired.Error.Retryable {
				t.Fatalf("an expired call to %s = %+v (error %+v)", callee, expired, expired.Error)
			}
			if got, err := CallInto[int](client, callee, "writes", nil, crossLangTimeout); err != nil || got != 0 {
				t.Fatalf("%s ran an expired call: writes = %d, %v", callee, got, err)
			}
			if live := write(0); live.Status != wire.StatusOK {
				t.Fatalf("a call without a deadline to %s = %+v", callee, live.Error)
			}
			if got, err := CallInto[int](client, callee, "writes", nil, crossLangTimeout); err != nil || got != 1 {
				t.Fatalf("%s writes = %d, %v; want 1", callee, got, err)
			}
		})
	}
}

// The latch a peer is held on: it answers a call only when the test releases it.
const (
	latchName = "latch"
	latchHold = time.Minute // how long a held peer waits for the latch at most; released long before
)

// holdPeer takes one place in a peer's mailbox and keeps it for as long as the test needs: the peer
// relays a call to the latch, which the test answers only on release, so the peer's handler is
// busy until then - exactly until then, however slow the machine, which a timed hold cannot
// promise. holdPeer returns once the peer's call has reached the latch, so the relay is running
// and everything sent to the peer from now on waits behind it. A hold the test does not release
// is released on cleanup, so a failing test still lets the peer drain.
func holdPeer(t *testing.T, client *Client, latch *nats.Subscription, peer string) (release func()) {
	t.Helper()
	relayed := make(chan error, 1)
	go func() {
		reply, err := CallInto[relayReply](client, peer, "relay",
			relayRequest{App: crossLangApp, Target: latchName, Op: "wait", TimeoutMs: int(latchHold.Milliseconds())},
			latchHold+crossLangTimeout)
		if err == nil && !reply.OK {
			err = errors.New(reply.Text)
		}
		relayed <- err
	}()
	held, err := latch.NextMsg(crossLangTimeout)
	if err != nil {
		t.Fatalf("%s did not reach the latch: %v", peer, err)
	}

	var once sync.Once
	open := func() {
		once.Do(func() {
			var req wire.Envelope
			_ = json.Unmarshal(held.Data, &req)
			_ = held.Respond(mustJSON(OKReply(req, "released")))
		})
	}
	t.Cleanup(open)
	return func() {
		t.Helper()
		open()
		select {
		case err := <-relayed:
			if err != nil {
				t.Fatalf("%s's hold on the latch ended with: %v", peer, err)
			}
		case <-time.After(crossLangTimeout):
			t.Fatalf("%s did not return from the latch once released", peer)
		}
	}
}

// overloadView is what a heartbeat says about a full mailbox; every SDK must say the same.
type overloadView struct {
	depth, max, inFlight          int
	overloaded, dropped, natsDrop uint64
}

func overloadViewOf(m wire.HeartbeatMetrics) overloadView {
	return overloadView{depth: m.MailboxDepth, max: m.MailboxMax, inFlight: m.InFlight,
		overloaded: m.OverloadedTotal, dropped: m.DroppedTotal, natsDrop: m.NatsDroppedTotal}
}

// TestCrossLanguageOverload: a full mailbox looks the same whichever SDK holds it and whichever SDK
// calls it. Each language runs a small peer, whose mailbox takes a handful of messages, and each
// small peer in turn is filled the same way: a held call (holdPeer) and casts behind it up to the
// limit. Then:
//   - every caller - Go, TS and Python - gets the typed, retryable overloaded error at once, with
//     the same words, and its SDK's own overload check recognises it;
//   - casts sent into the full mailbox are dropped;
//   - the heartbeat reports the same depth (the held call plus the waiting casts), limit and
//     counters in every SDK;
//   - once released, every cast sent was either handled or counted as dropped.
//
// The callers are separate peers from the small ones (a full peer could not relay a call itself),
// so the same language calls itself too.
func TestCrossLanguageOverload(t *testing.T) {
	const (
		limit   = 4         // the small peers' mailbox
		queued  = limit - 1 // casts waiting behind the held call: the mailbox is then full
		spilled = 10        // casts sent into the full mailbox
		sent    = queued + spilled
	)
	bun, python, peers := crossLangTools(t)
	eth := dispatchEther(t)
	nc := eth.Conn()
	client := NewClient(nc, crossLangApp)
	languages := []string{"go", "ts", "py"}
	small := map[string]string{"go": "go-small", "ts": "ts-small", "py": "py-small"}

	latch, err := nc.SubscribeSync(CallSubject(crossLangApp, latchName))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = latch.Unsubscribe() })
	beats := map[string]func(string, func(wire.HeartbeatMetrics) bool) wire.HeartbeatMetrics{}
	for _, lang := range languages {
		beats[lang] = heartbeats(t, nc, small[lang])
	}

	// The foreign peers start first: the Go peer's limit goes into this process's environment,
	// which they would otherwise inherit, and the callers must keep the default limit.
	smallEnv := []string{wire.EnvMailboxMax + "=" + strconv.Itoa(limit), obs.EnvHeartbeatIntervalMs + "=100"}
	tsPeer, pyPeer := filepath.Join(peers, "peer.ts"), append(python, filepath.Join(peers, "peer.py"))
	startForeignPeer(t, eth, "ts", nil, bun, tsPeer)
	startForeignPeer(t, eth, "py", nil, pyPeer...)
	startForeignPeer(t, eth, small["ts"], smallEnv, bun, tsPeer)
	startForeignPeer(t, eth, small["py"], smallEnv, pyPeer...)
	t.Setenv(wire.EnvMailboxMax, strconv.Itoa(limit))
	runThrall(t, eth, crossLangApp, small["go"], func() error { return Start(goPeerDef()) })

	// Every SDK answers a full mailbox in the words of the canonical builder.
	refusal := overloadedReply(wire.Envelope{}, limit, wire.DefaultMailboxMaxBytes).Error
	wantRefusal := callOutcome{typed: true, errType: wire.ErrOverloaded, message: refusal.Message, retryable: true,
		overloaded: true, text: wire.ErrOverloaded + ": " + refusal.Message}

	for _, callee := range languages {
		peer, awaitBeat := small[callee], beats[callee]
		t.Run("full mailbox of "+callee, func(t *testing.T) {
			release := holdPeer(t, client, latch, peer)
			for i := range queued {
				if err := client.Cast(peer, "tick", i); err != nil {
					t.Fatal(err)
				}
			}
			full := awaitBeat("the held call and the waiting casts", func(m wire.HeartbeatMetrics) bool {
				return m.MailboxDepth == 1+queued
			})
			if got, want := overloadViewOf(full), (overloadView{depth: 1 + queued, max: limit, inFlight: 1}); got != want {
				t.Fatalf("%s's heartbeat with a full mailbox:\n got %+v\nwant %+v", callee, got, want)
			}

			for _, caller := range languages {
				if got := callFrom(t, client, caller, peer, "ticks", nil); got != wantRefusal {
					t.Fatalf("a call from %s to the full %s:\n got %+v\nwant %+v", caller, callee, got, wantRefusal)
				}
			}

			for i := range spilled {
				if err := client.Cast(peer, "tick", queued+i); err != nil {
					t.Fatal(err)
				}
			}
			if err := nc.Flush(); err != nil {
				t.Fatal(err)
			}
			spill := awaitBeat("the spilled casts dropped", func(m wire.HeartbeatMetrics) bool {
				return m.DroppedTotal+m.NatsDroppedTotal == spilled
			})
			want := overloadView{depth: 1 + queued, max: limit, inFlight: 1, overloaded: uint64(len(languages)), dropped: spilled}
			if got := overloadViewOf(spill); got != want {
				t.Fatalf("%s's heartbeat after the spill:\n got %+v\nwant %+v", callee, got, want)
			}

			release()
			idle := awaitBeat("an empty mailbox", func(m wire.HeartbeatMetrics) bool { return m.MailboxDepth == 0 && m.InFlight == 0 })
			handled, err := CallInto[tickCount](client, peer, "ticks", nil, crossLangTimeout)
			if err != nil {
				t.Fatal(err)
			}
			if handled.Ticks != queued {
				t.Fatalf("%s handled %d casts, want the %d that fit behind the held call", callee, handled.Ticks, queued)
			}
			if accounted := uint64(handled.Ticks) + idle.DroppedTotal + idle.NatsDroppedTotal; accounted != sent {
				t.Fatalf("%s: handled %d + dropped %d + dropped by the library %d = %d, want %d sent",
					callee, handled.Ticks, idle.DroppedTotal, idle.NatsDroppedTotal, accounted, sent)
			}
		})
	}
}
