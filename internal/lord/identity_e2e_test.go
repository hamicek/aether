package lord

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/ether"
	"github.com/hamicek/aether/internal/identity"
	"github.com/hamicek/aether/internal/registry"
	"github.com/hamicek/aether/internal/wire"
	"github.com/hamicek/aether/sdk/go/thrall"
)

// The identity tests run the call graph identities were asked for: a memory that only the runner and
// the orchestrator may call, and a console that may call the orchestrator alone. Every thrall is the
// same program, which does as it is told - including what a hostile thrall would do, past the SDK and
// straight on its connection.

const identityProbeEnv = "AETHER_IDENTITY_PROBE"

// rawSend is a message a probe puts on its connection as it is.
type rawSend struct {
	Subject string `json:"subject"`
	Reply   string `json:"reply,omitempty"`
	Data    string `json:"data,omitempty"`
}

type probeCall struct {
	Target string `json:"target"`
	Op     string `json:"op"`
	Idem   string `json:"idem,omitempty"`
}

func runIdentityProbe() {
	const limit = 2 * time.Second
	type notes = []string
	def := thrall.Def[notes]{
		Idempotent: true,
		Init:       func(*thrall.Ctx) (notes, error) { return nil, nil },
		HandleCall: map[string]thrall.CallFn[notes]{
			"whoami": func(_ json.RawMessage, s notes, ctx *thrall.Ctx) (any, notes, error) {
				return ctx.Caller().String(), s, nil
			},
			// order is an operation worth forging: it leaves a note of who gave it.
			"order": func(_ json.RawMessage, s notes, ctx *thrall.Ctx) (any, notes, error) {
				return "done for " + ctx.Caller().String(), append(s, "order from "+ctx.Caller().String()), nil
			},
			"notes": func(_ json.RawMessage, s notes, _ *thrall.Ctx) (any, notes, error) {
				return append([]string{}, s...), s, nil
			},
			"call": func(p json.RawMessage, s notes, ctx *thrall.Ctx) (any, notes, error) {
				var c probeCall
				if err := json.Unmarshal(p, &c); err != nil {
					return nil, s, err
				}
				var opts []thrall.SendOption
				if c.Idem != "" {
					opts = append(opts, thrall.WithIdempotencyKey(c.Idem))
				}
				out, err := ctx.Call(c.Target, c.Op, nil, limit, opts...)
				if errors.Is(err, thrall.ErrNotAllowed) {
					return nil, s, thrall.Refuse("not_allowed", err.Error())
				}
				return out, s, err
			},
			"cast": func(p json.RawMessage, s notes, ctx *thrall.Ctx) (any, notes, error) {
				var c probeCall
				if err := json.Unmarshal(p, &c); err != nil {
					return nil, s, err
				}
				return nil, s, ctx.Cast(c.Target, c.Op, nil)
			},
			"cast_confirmed": func(p json.RawMessage, s notes, ctx *thrall.Ctx) (any, notes, error) {
				var c probeCall
				if err := json.Unmarshal(p, &c); err != nil {
					return nil, s, err
				}
				var opts []thrall.SendOption
				if c.Idem != "" {
					opts = append(opts, thrall.WithIdempotencyKey(c.Idem))
				}
				return nil, s, ctx.CastConfirmed(c.Target, c.Op, nil, limit, opts...)
			},
			// raw sends past the SDK and answers what the server had to say about it.
			"raw": func(p json.RawMessage, s notes, ctx *thrall.Ctx) (any, notes, error) {
				var r rawSend
				if err := json.Unmarshal(p, &r); err != nil {
					return nil, s, err
				}
				return serverVerdict(ctx.NATS, func() error {
					return ctx.NATS.PublishMsg(&nats.Msg{Subject: r.Subject, Reply: r.Reply, Data: []byte(r.Data)})
				}), s, nil
			},
			"listen": func(p json.RawMessage, s notes, ctx *thrall.Ctx) (any, notes, error) {
				var subject string
				if err := json.Unmarshal(p, &subject); err != nil {
					return nil, s, err
				}
				return serverVerdict(ctx.NATS, func() error {
					_, err := ctx.NATS.SubscribeSync(subject)
					return err
				}), s, nil
			},
			"append": func(p json.RawMessage, s notes, ctx *thrall.Ctx) (any, notes, error) {
				return nil, s, ctx.Append(p)
			},
			"kvput": func(p json.RawMessage, s notes, ctx *thrall.Ctx) (any, notes, error) {
				js, err := ctx.NATS.JetStream(nats.MaxWait(limit))
				if err != nil {
					return nil, s, err
				}
				kv, err := js.CreateKeyValue(&nats.KeyValueConfig{Bucket: "own"})
				if err != nil {
					return nil, s, err
				}
				_, err = kv.Put("k", p)
				return nil, s, err
			},
			"spawn": func(p json.RawMessage, s notes, ctx *thrall.Ctx) (any, notes, error) {
				var spec wire.SpawnSpec
				if err := json.Unmarshal(p, &spec); err != nil {
					return nil, s, err
				}
				name, err := ctx.StartChild(spec, limit)
				if err != nil {
					return nil, s, thrall.Refuse("spawn", err.Error())
				}
				return name, s, nil
			},
			"stop": func(p json.RawMessage, s notes, ctx *thrall.Ctx) (any, notes, error) {
				var name string
				if err := json.Unmarshal(p, &name); err != nil {
					return nil, s, err
				}
				return nil, s, ctx.StopChild(name, 2*limit)
			},
			// replay answers how many events the thrall's log holds.
			"replay": func(_ json.RawMessage, s notes, ctx *thrall.Ctx) (any, notes, error) {
				n, err := thrall.Rebuild(ctx, 0, func(_ json.RawMessage, n int) (int, error) { return n + 1, nil })
				if errors.Is(err, thrall.ErrNotAllowed) {
					return nil, s, thrall.Refuse("not_allowed", err.Error())
				}
				return n, s, err
			},
			"uid": func(_ json.RawMessage, s notes, _ *thrall.Ctx) (any, notes, error) {
				return fmt.Sprint(os.Getuid()), s, nil
			},
			// read answers the content of a file, or why it could not be read.
			"read": func(p json.RawMessage, s notes, _ *thrall.Ctx) (any, notes, error) {
				var path string
				if err := json.Unmarshal(p, &path); err != nil {
					return nil, s, err
				}
				data, err := os.ReadFile(path)
				if err != nil {
					return err.Error(), s, nil
				}
				return string(data), s, nil
			},
			"epoch": func(_ json.RawMessage, s notes, ctx *thrall.Ctx) (any, notes, error) {
				return ctx.SingletonEpoch, s, nil
			},
			// keyInChild says whether a program the thrall starts gets the thrall's key.
			"keyInChild": func(_ json.RawMessage, s notes, _ *thrall.Ctx) (any, notes, error) {
				out, err := exec.Command("env").Output()
				return strings.Contains(string(out), wire.EnvNkey), s, err
			},
		},
		HandleCast: map[string]thrall.CastFn[notes]{
			"note": func(_ json.RawMessage, s notes, ctx *thrall.Ctx) (notes, error) {
				return append(s, "note from "+ctx.Caller().String()), nil
			},
			"die": func(json.RawMessage, notes, *thrall.Ctx) (notes, error) {
				os.Exit(1)
				return nil, nil
			},
			// report notes what another thrall has to say.
			"report": func(p json.RawMessage, s notes, _ *thrall.Ctx) (notes, error) {
				var what string
				err := json.Unmarshal(p, &what)
				return append(s, what), err
			},
		},
	}
	if err := thrall.Start(def); err != nil {
		fmt.Fprintln(os.Stderr, "identity probe:", err)
		os.Exit(2)
	}
}

// serverVerdict sends something, waits for the server to have dealt with it and returns its refusal.
// The connection keeps its last error, so only one that came with this send counts.
func serverVerdict(nc *nats.Conn, send func() error) string {
	before := nc.LastError()
	err := send()
	if err == nil {
		err = nc.Flush()
	}
	if err == nil {
		if last := nc.LastError(); last != before {
			err = last
		}
	}
	if err != nil {
		return err.Error()
	}
	return "accepted"
}

// identityTestLauncher is the launcher startIdentified puts in front of the thralls; nil = none.
var identityTestLauncher []string

// identityProbe is the command line of the program every thrall of these tests runs: the probe below in
// Go, unless a test put another one in its place (identity_crosslang_test.go).
var identityProbe = goIdentityProbe

func goIdentityProbe(t *testing.T) string {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return identityProbeEnv + "=1 exec " + exe
}

// identified is a running node with identities, as the operator sees it.
type identified struct {
	t   *testing.T
	app string
	eth *ether.Ether
	cli *thrall.Client
}

func startIdentified(t *testing.T, app string, specs ...ThrallSpec) *identified {
	t.Helper()
	m := &Manifest{App: app, Strategy: "one_for_one", Identity: Identity{Enabled: true}, Thralls: specs, Launcher: identityTestLauncher}
	for i := range m.Thralls {
		if m.Thralls[i].Cmd == "" {
			m.Thralls[i].Cmd = identityProbe(t)
		}
		m.Thralls[i].Restart = "permanent"
	}
	m.applyDefaults()
	if err := m.validate(); err != nil {
		t.Fatalf("manifest: %v", err)
	}
	eth, err := ether.Start(context.Background(), m.Nats, ether.WithApp(app), ether.WithIdentities())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(eth.Stop)
	startLord(t, eth, m)
	for _, s := range specs {
		waitReady(t, eth, s.Name)
	}
	seed, err := eth.Identities().IssueOperator(app)
	if err != nil {
		t.Fatal(err)
	}
	opts, err := identity.Options(wire.OperatorCaller, []byte(seed))
	if err != nil {
		t.Fatal(err)
	}
	nc, err := nats.Connect(eth.URL(), opts...)
	if err != nil {
		t.Fatalf("operator: %v", err)
	}
	t.Cleanup(nc.Close)
	return &identified{t: t, app: app, eth: eth, cli: thrall.NewClient(nc, app)}
}

// ask calls op of a thrall as the operator.
func (n *identified) ask(name, op string, payload any) (json.RawMessage, error) {
	return n.cli.Call(name, op, payload, 5*time.Second, thrall.WithWaitForTarget(5*time.Second))
}

// must is ask for a call that has to succeed, decoded to a string.
func (n *identified) must(name, op string, payload any) string {
	n.t.Helper()
	raw, err := n.ask(name, op, payload)
	if err != nil {
		n.t.Fatalf("%s of %s: %v", op, name, err)
	}
	var s string
	if len(raw) == 0 || string(raw) == "null" {
		return ""
	}
	if err := json.Unmarshal(raw, &s); err != nil {
		return string(raw)
	}
	return s
}

func (n *identified) notes(name string) []string {
	n.t.Helper()
	raw, err := n.ask(name, "notes", nil)
	if err != nil {
		n.t.Fatalf("notes of %s: %v", name, err)
	}
	var notes []string
	if err := json.Unmarshal(raw, &notes); err != nil {
		n.t.Fatal(err)
	}
	return notes
}

// order is a well-formed order, the message an attack tries to get to the memory.
func order(from string) string {
	e := wire.Envelope{V: 1, ID: "forged", Kind: wire.KindCall, From: from, Op: "order"}
	data, err := json.Marshal(e)
	if err != nil {
		panic(err)
	}
	return string(data)
}

func registryPID(t *testing.T, eth *ether.Ether, name string) (int, bool) {
	t.Helper()
	reg, err := registry.Open(eth.State())
	if err != nil {
		t.Fatalf("registry.Open: %v", err)
	}
	e, ok, err := reg.Get(name)
	return e.PID, err == nil && ok && e.Status == "ready" && e.PID > 0
}

func graph() []ThrallSpec {
	return []ThrallSpec{
		{Name: "memory", EventLog: true, EventLogUse: "audit"},
		{Name: "registry"},
		{Name: "runner", EventLog: true, EventLogUse: "audit", Calls: []string{"memory", "registry"}},
		{Name: "orchestrator", Calls: []string{"memory", "runner", "registry", "console"}},
		{Name: "console", Calls: []string{"orchestrator", "registry:whoami"}},
	}
}

func TestIdentityAllowedCallCarriesItsCaller(t *testing.T) {
	n := startIdentified(t, "idallowed", graph()...)
	for _, caller := range []string{"runner", "orchestrator"} {
		if got := n.must(caller, "call", probeCall{Target: "memory", Op: "whoami"}); got != caller {
			t.Errorf("the memory saw %q calling, want %q", got, caller)
		}
	}
	if got := n.must("memory", "whoami", nil); got != wire.OperatorCaller {
		t.Errorf("the memory saw the operator as %q", got)
	}
	// A name the caller writes into its message changes nothing.
	me := wire.CallFrom(n.app, "memory", "runner", "order")
	if got := n.must("runner", "raw", rawSend{Subject: me, Data: order("orchestrator")}); got != "accepted" {
		t.Fatalf("the runner's own call: %s", got)
	}
	if got := n.notes("memory"); !slices.Equal(got, []string{"order from runner"}) {
		t.Errorf("the memory noted %q, want the order to be the runner's", got)
	}
	n.must("runner", "cast", probeCall{Target: "memory", Op: "note"})
	waitFor(t, 5*time.Second, "the cast", func() bool { return slices.Contains(n.notes("memory"), "note from runner") })
}

func TestIdentityForbiddenCallIsRefused(t *testing.T) {
	n := startIdentified(t, "idforbidden", graph()...)
	start := time.Now()
	_, err := n.ask("console", "call", probeCall{Target: "memory", Op: "order"})
	if thrall.RefusalCode(err) != "not_allowed" {
		t.Fatalf("the console's call to the memory: %v", err)
	}
	if took := time.Since(start); took > time.Second {
		t.Errorf("the refusal took %s, it must not wait for a timeout", took)
	}
	// One operation of a target does not open the others.
	if got := n.must("console", "call", probeCall{Target: "registry", Op: "whoami"}); got != "console" {
		t.Errorf("the registry saw %q", got)
	}
	if _, err := n.ask("console", "call", probeCall{Target: "registry", Op: "order"}); thrall.RefusalCode(err) != "not_allowed" {
		t.Errorf("an operation that is not listed: %v", err)
	}
	// Past the SDK it is the server that refuses.
	for _, subject := range []string{
		wire.CallFrom(n.app, "memory", "console", "order"),
		wire.CallFrom(n.app, "registry", "console", "order"),
		wire.Call(n.app, "memory"),
	} {
		if got := n.must("console", "raw", rawSend{Subject: subject, Data: order("")}); !strings.Contains(strings.ToLower(got), "permissions violation") {
			t.Errorf("%s: %s", subject, got)
		}
	}
	if got := n.notes("memory"); len(got) != 0 {
		t.Errorf("the memory carried out %q", got)
	}
	// Nor does it help to address the listed operation and to ask for another inside.
	n.must("console", "raw", rawSend{Subject: wire.CallFrom(n.app, "registry", "console", "whoami"), Data: order("")})
	if got := n.notes("registry"); len(got) != 0 {
		t.Errorf("the registry carried out %q", got)
	}
}

// Every way to pass for another thrall found so far, tried by a thrall with its ordinary rights.
func TestIdentityCannotBeForged(t *testing.T) {
	n := startIdentified(t, "idforged", graph()...)
	victim := wire.CallFrom(n.app, "memory", "orchestrator", "order")
	refused := func(what, verdict string) {
		t.Helper()
		if !strings.Contains(strings.ToLower(verdict), "permissions violation") {
			t.Errorf("%s: %s", what, verdict)
		}
	}
	refused("a call under a foreign name", n.must("runner", "raw", rawSend{Subject: victim, Data: order("orchestrator")}))
	refused("reading foreign replies", n.must("runner", "listen", wire.IdentityInbox("orchestrator")+".>"))
	refused("reading all replies", n.must("runner", "listen", "_INBOX.>"))
	refused("listening to the memory's calls", n.must("runner", "listen", wire.CallsFromAnyone(n.app, "memory")))
	refused("reading back its own log", n.must("runner", "raw", rawSend{Subject: wire.StateAPI + "DIRECT.GET." + wire.EventLogStream(n.app, "runner") + "." + wire.EventLog(n.app, "runner"), Reply: victim}))
	refused("storing in a KV bucket", n.must("runner", "raw", rawSend{Subject: "$KV.own.k", Data: order("")}))
	refused("creating a stream", n.must("runner", "raw", rawSend{Subject: wire.StateAPI + "STREAM.CREATE.own", Data: "{}"}))
	refused("starting a child", n.must("runner", "raw", rawSend{Subject: wire.LordCtlFrom("runner"), Data: "{}"}))
	refused("a foreign heartbeat", n.must("runner", "raw", rawSend{Subject: wire.Heartbeat("memory"), Data: "{}"}))
	refused("a command to a thrall", n.must("runner", "raw", rawSend{Subject: wire.Ctl("memory"), Data: "{}"}))

	// The server lets these through, as it does not look at where a reply goes. What arrives at the
	// memory is no order.
	accepted := func(what string, r rawSend) {
		t.Helper()
		if got := n.must("runner", "raw", r); got != "accepted" {
			t.Errorf("%s: %s", what, got)
		}
	}
	accepted("the ack of its own event", rawSend{Subject: wire.EventLog(n.app, "runner"), Reply: victim, Data: order("")})
	accepted("the lord's lease", rawSend{Subject: wire.StateAPI + "DIRECT.GET.KV_aether_lords.$KV.aether_lords." + n.app, Reply: victim})
	accepted("a stream info", rawSend{Subject: wire.StateAPI + "STREAM.INFO.KV_aether_lords", Reply: victim, Data: order("")})
	accepted("the registry's answer", rawSend{Subject: wire.CallFrom(n.app, "registry", "runner", "order"), Reply: victim, Data: order("")})
	time.Sleep(300 * time.Millisecond)
	if got := n.notes("memory"); len(got) != 0 {
		t.Errorf("the memory carried out %q", got)
	}
	// The registry did not even handle a call that wanted its answer sent elsewhere.
	if got := n.notes("registry"); len(got) != 0 {
		t.Errorf("the registry carried out %q", got)
	}
}

// A thrall granted kv can store an order and have the server deliver it, only not to where the orders are
// taken: its JetStream is in an account of its own.
func TestIdentityKVThrallCannotForge(t *testing.T) {
	specs := append(graph(), ThrallSpec{Name: "keeper", Grants: []string{"kv"}})
	n := startIdentified(t, "idkeeper", specs...)
	n.must("keeper", "kvput", json.RawMessage(order("")))
	victim := wire.CallFrom(n.app, "memory", "orchestrator", "order")
	if got := n.must("keeper", "raw", rawSend{Subject: "$JS.API.DIRECT.GET.KV_own.$KV.own.k", Reply: victim}); got != "accepted" {
		t.Errorf("the request: %s", got)
	}
	time.Sleep(300 * time.Millisecond)
	if got := n.notes("memory"); len(got) != 0 {
		t.Errorf("the memory carried out %q", got)
	}
}

// answeredRequests are the requests of an ordinary thrall that JetStream answers: each of them is a way
// to have the server publish on the thrall's behalf.
func answeredRequests(app, self string) map[string]rawSend {
	return map[string]rawSend{
		"a missing lease":  {Subject: wire.StateAPI + "DIRECT.GET.KV_aether_lords.$KV.aether_lords.nobody"},
		"the lord's lease": {Subject: wire.StateAPI + "DIRECT.GET.KV_aether_lords.$KV.aether_lords." + app},
		"a stream info":    {Subject: wire.StateAPI + "STREAM.INFO.KV_aether_lords"},
		"its own event":    {Subject: wire.EventLog(app, self), Data: "{}"},
	}
}

// The answer to a request goes where the request says. The server refuses a request that names the
// JetStream API there, which would delete or purge any stream, whatever the answer holds.
func TestIdentityThrallCannotDeleteAStreamThroughAReply(t *testing.T) {
	n := startIdentified(t, "idharm", graph()...)
	js, err := n.eth.State().JetStream()
	if err != nil {
		t.Fatal(err)
	}
	log := wire.EventLogStream(n.app, "memory")
	n.must("memory", "append", "remember")
	for what, request := range answeredRequests(n.app, "runner") {
		for _, reply := range []string{"$JS.API.STREAM.DELETE." + log, "$JS.API.STREAM.PURGE." + log} {
			request.Reply = reply
			if got := n.must("runner", "raw", request); !strings.Contains(got, "Publish with Reply of") {
				t.Errorf("%s answered to %s: %s", what, reply, got)
			}
		}
	}
	// The server deals with an API request on its own time.
	time.Sleep(300 * time.Millisecond)
	si, err := js.StreamInfo(log)
	if err != nil {
		t.Fatalf("the memory's log: %v", err)
	}
	if si.State.Msgs != 1 {
		t.Errorf("the memory's log holds %d events, want the one it appended", si.State.Msgs)
	}
}

// Nor does an answer land in what the streams capture: the log of another thrall or the lord's leases.
func TestIdentityThrallCannotWriteThroughAReply(t *testing.T) {
	n := startIdentified(t, "idwrite", graph()...)
	js, err := n.eth.State().JetStream()
	if err != nil {
		t.Fatal(err)
	}
	for _, target := range []struct{ stream, subject string }{
		{wire.EventLogStream(n.app, "memory"), wire.EventLog(n.app, "memory")},
		{"KV_aether_lords", "$KV.aether_lords.another"},
	} {
		for what, request := range answeredRequests(n.app, "runner") {
			request.Reply = target.subject
			if got := n.must("runner", "raw", request); got != "accepted" {
				t.Errorf("%s answered to %s: %s", what, target.subject, got)
			}
		}
		time.Sleep(300 * time.Millisecond)
		si, err := js.StreamInfo(target.stream, &nats.StreamInfoRequest{SubjectsFilter: target.subject})
		if err != nil {
			t.Fatal(err)
		}
		if got := si.State.Subjects[target.subject]; got != 0 {
			t.Errorf("%d answers in %s", got, target.stream)
		}
	}
}

// An answer may come where a thrall waits for the orders of its lord, or for what is no envelope yet. It is
// no order: the thrall goes on and still hears the lord.
func TestIdentityAnswerIsNoOrderToEnd(t *testing.T) {
	n := startIdentified(t, "idctl", graph()...)
	before, ok := registryPID(t, n.eth, "memory")
	if !ok {
		t.Fatal("no pid of the memory")
	}
	for what, request := range answeredRequests(n.app, "runner") {
		for _, reply := range []string{wire.Ctl("memory"), wire.Info(n.app, "memory")} {
			request.Reply = reply
			if got := n.must("runner", "raw", request); got != "accepted" {
				t.Errorf("%s answered to %s: %s", what, reply, got)
			}
		}
	}
	time.Sleep(500 * time.Millisecond)
	n.must("memory", "whoami", nil)
	if pid, _ := registryPID(t, n.eth, "memory"); pid != before {
		t.Fatalf("the memory was restarted (pid %d, then %d)", before, pid)
	}
	drain, err := json.Marshal(wire.Envelope{V: 1, Kind: wire.KindCtl, Op: "drain"})
	if err != nil {
		t.Fatal(err)
	}
	if err := n.eth.Conn().Publish(wire.Ctl("memory"), drain); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 15*time.Second, "the memory to end on a drain and come back", func() bool {
		pid, ok := registryPID(t, n.eth, "memory")
		return ok && pid != before
	})
}

func TestIdentityDurableCastKeepsItsCaller(t *testing.T) {
	specs := graph()
	specs[0].Durable = true
	n := startIdentified(t, "iddurable", specs...)
	n.must("runner", "cast", probeCall{Target: "memory", Op: "note"})
	n.must("orchestrator", "cast_confirmed", probeCall{Target: "memory", Op: "note"})
	waitFor(t, 10*time.Second, "both casts", func() bool {
		return slices.Equal(n.notes("memory"), []string{"note from runner", "note from orchestrator"})
	})
	// A stored cast whose content does not match its subject is dropped, not handled.
	n.must("runner", "raw", rawSend{Subject: wire.CastFrom(n.app, "memory", "runner", "note"), Data: order("")})
	n.must("runner", "cast", probeCall{Target: "memory", Op: "note"})
	waitFor(t, 10*time.Second, "the next cast", func() bool { return len(n.notes("memory")) == 3 })
}

func TestIdentityIdempotencyKeyIsTheCallersOwn(t *testing.T) {
	n := startIdentified(t, "ididem", graph()...)
	for _, caller := range []string{"runner", "orchestrator"} {
		want := "done for " + caller
		for range 2 {
			if got := n.must(caller, "call", probeCall{Target: "memory", Op: "order", Idem: "same"}); got != want {
				t.Errorf("%s got the reply %q, want %q", caller, got, want)
			}
		}
	}
	if got := n.notes("memory"); len(got) != 2 {
		t.Errorf("the memory carried out %q, want one order of each", got)
	}
}

// The mailbox stream itself drops a second message with the same id, before the target sees either.
func TestIdentityConfirmedCastsWithTheSameKey(t *testing.T) {
	specs := graph()
	specs[0].Durable = true
	n := startIdentified(t, "idconfirmed", specs...)
	for _, caller := range []string{"runner", "orchestrator", "runner"} {
		n.must(caller, "cast_confirmed", probeCall{Target: "memory", Op: "note", Idem: "order-42"})
	}
	want := []string{"note from runner", "note from orchestrator"}
	waitFor(t, 10*time.Second, "a cast of each", func() bool { return slices.Equal(n.notes("memory"), want) })
	time.Sleep(200 * time.Millisecond)
	if got := n.notes("memory"); !slices.Equal(got, want) {
		t.Errorf("the memory noted %q, want %q", got, want)
	}
}

// The lord may publish anywhere, so a request must not say where its answer goes.
func TestIdentityLordAnswersOnlyTheSender(t *testing.T) {
	n := startIdentified(t, "idlordreply", ThrallSpec{Name: "parent", Grants: []string{"spawn"}})
	heard, err := n.eth.Conn().SubscribeSync("somewhere.>")
	if err != nil {
		t.Fatal(err)
	}
	inbox, err := n.eth.Conn().SubscribeSync(wire.IdentityInbox("other") + ".>")
	if err != nil {
		t.Fatal(err)
	}
	for _, reply := range []string{"somewhere.else", wire.IdentityInbox("other") + ".x"} {
		n.must("parent", "raw", rawSend{Subject: wire.LordCtlFrom("parent"), Reply: reply, Data: `{"v":1,"kind":"ctl","op":"stop","payload":{"name":"x"}}`})
	}
	// An ordinary request is handled after those two, so their answers would be here by now.
	if _, err := n.ask("parent", "stop", "x"); err == nil || !strings.Contains(err.Error(), "no child named") {
		t.Errorf("a proper request: %v", err)
	}
	for _, sub := range []*nats.Subscription{heard, inbox} {
		if m, err := sub.NextMsg(100 * time.Millisecond); err == nil {
			t.Errorf("the lord answered to %s: %s", m.Subject, m.Data)
		}
	}
}

func TestIdentityRuntimeChild(t *testing.T) {
	specs := append(graph(), ThrallSpec{Name: "parent", Grants: []string{"spawn"}, Calls: []string{"memory:whoami", "kid"}})
	n := startIdentified(t, "idchild", specs...)
	child := func(name string, calls, grants []string) wire.SpawnSpec {
		return wire.SpawnSpec{Name: name, Cmd: identityProbe(t), Calls: calls, Grants: grants}
	}
	if got := n.must("parent", "spawn", child("kid", []string{"memory:whoami", "parent"}, nil)); got != "kid" {
		t.Fatalf("started %q", got)
	}
	for _, target := range []string{"memory", "parent"} {
		if got := n.must("kid", "call", probeCall{Target: target, Op: "whoami"}); got != "kid" {
			t.Errorf("%s saw %q", target, got)
		}
	}
	if got := n.must("parent", "call", probeCall{Target: "kid", Op: "whoami"}); got != "parent" {
		t.Errorf("the child saw %q", got)
	}
	for what, spec := range map[string]wire.SpawnSpec{
		"more operations than the parent": child("a", []string{"memory"}, nil),
		"a target the parent has not":     child("b", []string{"registry"}, nil),
		"a grant the parent has not":      child("c", nil, []string{"kv"}),
		"the operator's name":             child("_operator", nil, nil),
		"a name of the manifest":          child("orchestrator", nil, nil),
		"a log that does not say its use": {Name: "e", Cmd: "true", EventLog: true},
	} {
		if _, err := n.ask("parent", "spawn", spec); thrall.RefusalCode(err) != "spawn" {
			t.Errorf("a child with %s: %v", what, err)
		}
	}
	if _, err := n.ask("runner", "spawn", child("d", nil, nil)); thrall.RefusalCode(err) != "spawn" {
		t.Errorf("a child of a thrall without the grant: %v", err)
	}
}

// The mailbox of a runtime child is opened when the child is started.
func TestIdentityRuntimeChildWithAMailbox(t *testing.T) {
	n := startIdentified(t, "idchildmail", ThrallSpec{Name: "parent", Grants: []string{"spawn"}, Calls: []string{"kid"}})
	n.must("parent", "spawn", wire.SpawnSpec{Name: "kid", Cmd: identityProbe(t), Durable: true})
	n.must("parent", "cast_confirmed", probeCall{Target: "kid", Op: "note"})
	waitFor(t, 10*time.Second, "the stored cast", func() bool { return slices.Equal(n.notes("kid"), []string{"note from parent"}) })
}

// A runtime child says what its event log is for just as a manifest entry does.
func TestIdentityRuntimeChildReadsItsLog(t *testing.T) {
	n := startIdentified(t, "idchildlog", ThrallSpec{Name: "parent", Grants: []string{"spawn"}})
	for use, mayReplay := range map[string]bool{"rebuild": true, "audit": false} {
		n.must("parent", "spawn", wire.SpawnSpec{Name: use, Cmd: identityProbe(t), EventLog: true, EventLogUse: use})
		n.must(use, "append", json.RawMessage(`{}`))
		raw, err := n.ask(use, "replay", nil)
		if mayReplay && (err != nil || string(raw) != "1") {
			t.Errorf("a child with a log to rebuild from: %s, %v", raw, err)
		}
		if !mayReplay && thrall.RefusalCode(err) != "not_allowed" {
			t.Errorf("a child with a log to audit: %s, %v", raw, err)
		}
	}
}

// A key is good for as long as its child is: whoever kept a copy has nothing once the child is gone,
// be it stopped by its parent or ended on its own.
func TestIdentityEndsWithItsChild(t *testing.T) {
	n := startIdentified(t, "idgone", ThrallSpec{Name: "parent", Grants: []string{"spawn"}})
	for name, end := range map[string]func(){
		"stopped": func() { n.must("parent", "stop", "stopped") },
		"ended": func() {
			pid, ok := registryPID(t, n.eth, "ended")
			if !ok {
				t.Fatal("no pid of the child")
			}
			if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
				t.Fatal(err)
			}
		},
	} {
		kept := filepath.Join(t.TempDir(), "seed")
		n.must("parent", "spawn", wire.SpawnSpec{Name: name, Restart: "temporary",
			Cmd: fmt.Sprintf(`printf %%s "$%s" > '%s'; %s`, wire.EnvNkey, kept, identityProbe(t))})
		waitReady(t, n.eth, name)
		seed, err := os.ReadFile(kept)
		if err != nil {
			t.Fatal(err)
		}
		connects := func() bool {
			opts, err := identity.Options(name, seed)
			if err != nil {
				t.Fatal(err)
			}
			nc, err := nats.Connect(n.eth.URL(), opts...)
			if err != nil {
				return false
			}
			nc.Close()
			return true
		}
		if !connects() {
			t.Fatalf("%s: the copy of a live child's key does not work, the test proves nothing", name)
		}
		end()
		waitFor(t, 10*time.Second, name+": its key to end", func() bool { return !connects() })
	}
}

func TestIdentityKeepsOutsidersOff(t *testing.T) {
	specs := append(graph(), ThrallSpec{Name: "rich", Durable: true, Grants: []string{"kv"}}) // has every key there is
	n := startIdentified(t, "idoutside", specs...)
	if nc, err := nats.Connect(n.eth.URL()); err == nil {
		nc.Close()
		t.Error("a client without an identity got on the bus")
	}
	for _, name := range []string{"runner", "rich"} {
		if got := n.must(name, "keyInChild", nil); got != "false" {
			t.Errorf("a program started by %s inherits a key of it", name)
		}
	}
}

// A crashed thrall comes back with the rights it had.
func TestIdentitySurvivesRestart(t *testing.T) {
	n := startIdentified(t, "idrestart", graph()...)
	before, ok := registryPID(t, n.eth, "runner")
	if !ok {
		t.Fatal("no pid of the runner")
	}
	if err := syscall.Kill(before, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 15*time.Second, "the restarted runner", func() bool {
		pid, ok := registryPID(t, n.eth, "runner")
		return ok && pid != before
	})
	waitFor(t, 15*time.Second, "its call", func() bool {
		raw, err := n.ask("runner", "call", probeCall{Target: "memory", Op: "whoami"})
		return err == nil && string(raw) == `"runner"`
	})
}

// comesBackSoon shortens the ack wait of a durable thrall, so that a cast handed to a process that
// crashed comes back within the test.
func comesBackSoon(t *testing.T, n *identified, name string) {
	t.Helper()
	js, err := n.eth.State().JetStream()
	if err != nil {
		t.Fatal(err)
	}
	stream := wire.Stream(n.app, name)
	var ci *nats.ConsumerInfo
	waitFor(t, 5*time.Second, "the consumer of "+name, func() bool {
		ci, err = js.ConsumerInfo(stream, name)
		return err == nil
	})
	cfg := ci.Config
	cfg.AckWait = time.Second
	if _, err := js.UpdateConsumer(stream, &cfg); err != nil {
		t.Fatal(err)
	}
}

// What a durable thrall stored is there for it after a crash: its log and the casts it has not seen.
func TestIdentityDurableState(t *testing.T) {
	n := startIdentified(t, "idstate", ThrallSpec{Name: "store", Durable: true, EventLog: true, EventLogUse: "rebuild"},
		ThrallSpec{Name: "sender", Calls: []string{"store"}})
	for range 3 {
		n.must("store", "append", json.RawMessage(`{"n":1}`))
	}
	comesBackSoon(t, n, "store")
	before, ok := registryPID(t, n.eth, "store")
	if !ok {
		t.Fatal("no pid of the store")
	}
	if err := syscall.Kill(before, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	n.must("sender", "cast_confirmed", probeCall{Target: "store", Op: "note"})
	waitFor(t, 15*time.Second, "the cast sent while it was down", func() bool {
		raw, err := n.ask("store", "notes", nil)
		return err == nil && string(raw) == `["note from sender"]`
	})
	if got := n.must("store", "replay", nil); got != "3" {
		t.Errorf("replayed %s events, want 3", got)
	}
}

// A durable cast that crashes its thrall is given up, which takes the thrall's right to count its
// deliveries.
func TestIdentityPoisonCast(t *testing.T) {
	const maxDeliver = 2
	n := startIdentified(t, "idpoison", ThrallSpec{Name: "fragile", Durable: true, MaxDeliver: maxDeliver},
		ThrallSpec{Name: "sender", Calls: []string{"fragile"}})
	comesBackSoon(t, n, "fragile")

	n.must("sender", "cast", probeCall{Target: "fragile", Op: "die"})
	reg, err := registry.Open(n.eth.State())
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 30*time.Second, "the cast to be given up", func() bool {
		e, ok, err := reg.Get("fragile")
		return err == nil && ok && e.PoisonTotal == 1
	})
	n.must("sender", "cast", probeCall{Target: "fragile", Op: "note"})
	waitFor(t, 10*time.Second, "the cast after it", func() bool { return len(n.notes("fragile")) == 1 })
}

// A singleton watches its lock and every thrall the lease of its lord; a thrall that could not read them
// would stop itself.
func TestIdentitySingleton(t *testing.T) {
	n := startIdentified(t, "idsingle", ThrallSpec{Name: "only", Scope: "singleton"})
	if got := n.must("only", "epoch", nil); got == "0" || got == "" {
		t.Errorf("the singleton has the epoch %q", got)
	}
	before, _ := registryPID(t, n.eth, "only")
	time.Sleep(8 * time.Second) // longer than either may go unread
	if after, ok := registryPID(t, n.eth, "only"); !ok || after != before {
		t.Errorf("the singleton was restarted (pid %d, then %d)", before, after)
	}
	if _, err := n.ask("only", "call", probeCall{Target: "only", Op: "whoami"}); thrall.RefusalCode(err) != "not_allowed" {
		t.Errorf("a call nobody allowed: %v", err)
	}
}
