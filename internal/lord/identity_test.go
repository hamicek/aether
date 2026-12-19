package lord

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/ether"
	"github.com/hamicek/aether/internal/identity"
	"github.com/hamicek/aether/internal/wire"
)

func loadBody(t *testing.T, body string) (*Manifest, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "aether.toml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return LoadManifest(path)
}

func TestManifestIdentity(t *testing.T) {
	const on = "app = \"x\"\n[identity]\nenabled = true\n"
	const a = "[[thrall]]\nname = \"a\"\ncmd = \"true\"\n"
	const b = "[[thrall]]\nname = \"b\"\ncmd = \"true\"\n"
	for name, c := range map[string]struct {
		body string
		want string // "" = loads
	}{
		"rules and grants":           {on + a + "calls = [\"b\", \"b:ping\", \"*\"]\ngrants = [\"kv\", \"spawn\"]\n" + b, ""},
		"no calls":                   {on + a, ""},
		"calls without identities":   {"app = \"x\"\n" + a + "calls = [\"a\"]\n", "only with identities on"},
		"empty calls without them":   {"app = \"x\"\n" + a + "calls = []\n", "only with identities on"},
		"grants without identities":  {"app = \"x\"\n" + a + "grants = [\"kv\"]\n", "only with identities on"},
		"an unknown target":          {on + a + "calls = [\"c\"]\n" + b, "not a declared thrall"},
		"a target started later":     {on + a + "calls = [\"c\"]\ngrants = [\"spawn\"]\n", ""},
		"an unknown grant":           {on + a + "grants = [\"all\"]\n", "unknown grant"},
		"a malformed rule":           {on + a + "calls = [\"b:\"]\n" + b, "names no operation"},
		"the operator's name":        {on + "[[thrall]]\nname = \"_operator\"\ncmd = \"true\"\n", "does not start with _"},
		"a name of two tokens":       {on + "[[thrall]]\nname = \"a.b\"\ncmd = \"true\"\n", "consists of letters"},
		"an external bus":            {on + "[nats]\nmode = \"external\"\nurl = \"nats://x:4222\"\n" + a, "only the embedded bus"},
		"a leaf":                     {on + "[nats.leaf]\nremote = \"nats://x:7422\"\nsite = \"A\"\ndomain = \"a\"\n" + a, "not supported together"},
		"security":                   {on + "[nats.security]\nlisten = \"127.0.0.1:0\"\ntls_cert = \"c\"\ntls_key = \"k\"\nca = \"ca\"\nnkey_seed = \"n\"\n" + a, "not supported together"},
		"a log without a purpose":    {on + a + "event_log = true\n", "needs event_log_use"},
		"a log with one":             {on + a + "event_log = true\nevent_log_use = \"audit\"\n", ""},
		"a log without identities":   {"app = \"x\"\n" + a + "event_log = true\n", ""},
		"such names without the tie": {"app = \"x\"\n[[thrall]]\nname = \"_odd\"\ncmd = \"true\"\n", ""},
	} {
		_, err := loadBody(t, c.body)
		switch {
		case c.want == "" && err != nil:
			t.Errorf("%s: %v", name, err)
		case c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)):
			t.Errorf("%s: %v, want %q", name, err, c.want)
		}
	}
}

func TestEdgeCallsItsRoutesOnly(t *testing.T) {
	e := EdgeHTTPSpec{Name: "web", Routes: map[string]EdgeRoute{
		"GET /a": {Thrall: "a", Op: "get"}, "GET /a2": {Thrall: "a", Op: "get"}, "POST /b": {Thrall: "b", Op: "put"},
	}}
	if got := strings.Join(edgeCallsIf(true, e), " "); got != "a:get b:put" {
		t.Errorf("calls of the edge: %q", got)
	}
	if edgeCallsIf(false, e) != nil {
		t.Error("an edge has calls with identities off")
	}
}

// The process environment is as it was while identities are off, and a key the lord itself inherited
// never reaches a thrall.
func TestChildEnvIdentity(t *testing.T) {
	t.Setenv(wire.EnvNkey, "inherited")
	t.Setenv(wire.EnvRights, "inherited")
	count := func(c *child) (n int) {
		for _, kv := range c.env() {
			if strings.HasPrefix(kv, wire.EnvNkey) || strings.HasPrefix(kv, wire.EnvRights) {
				n++
				if strings.Contains(kv, "inherited") {
					t.Errorf("passed on: %s", kv)
				}
			}
		}
		return n
	}
	if got := count(&child{app: "x"}); got != 0 {
		t.Errorf("%d identity variables with identities off", got)
	}
	if got := count(&child{app: "x", identityKeys: ether.Keys{Bus: "s", Storage: "s", KV: "s"}, identityRights: "{}"}); got != 4 {
		t.Errorf("%d identity variables, want the key and the rights", got)
	}
}

// A durable mailbox made under the other setting listens where nobody sends any more. An empty one is
// replaced; casts that wait in it would be lost, so then the lord does not start. A stream that is
// not a mailbox of the lord's is left alone, empty or not.
func TestIdentityMailboxOfTheOtherSetting(t *testing.T) {
	dir := t.TempDir()
	// start provisions the mailbox of thrall "a" and then runs check against the bus.
	start := func(on bool, check func(js nats.JetStreamContext)) error {
		opts := []ether.StartOption{ether.WithApp("x")}
		if on {
			opts = append(opts, ether.WithIdentities())
		}
		eth, err := ether.Start(context.Background(), ether.Config{Mode: "embedded", StoreDir: dir}, opts...)
		if err != nil {
			t.Fatal(err)
		}
		defer eth.Stop()
		m := &Manifest{App: "x", Strategy: "one_for_one", Identity: Identity{Enabled: on},
			Thralls: []ThrallSpec{{Name: "a", Durable: true}}}
		l, err := New(m, eth)
		if err != nil {
			t.Fatal(err)
		}
		err = l.provisionStreams()
		if check != nil {
			js, jsErr := eth.State().JetStream()
			if jsErr != nil {
				t.Fatal(jsErr)
			}
			check(js)
		}
		return err
	}
	receivesOn := func(want string) func(nats.JetStreamContext) {
		return func(js nats.JetStreamContext) {
			si, err := js.StreamInfo(wire.Stream("x", "a"))
			if err != nil || !slices.Equal(si.Config.Subjects, []string{want}) {
				t.Errorf("the mailbox receives on %v, want %s (%v)", si, want, err)
			}
		}
	}
	cast := func(subject string) func(nats.JetStreamContext) {
		return func(js nats.JetStreamContext) {
			if _, err := js.Publish(subject, []byte("{}")); err != nil {
				t.Errorf("cast on %s: %v", subject, err)
			}
		}
	}
	plain, identified := wire.Cast("x", "a"), wire.CastsFromAnyone("x", "a")
	for _, step := range []struct {
		on    bool
		check func(nats.JetStreamContext)
	}{{false, receivesOn(plain)}, {true, receivesOn(identified)}, {false, receivesOn(plain)}, {false, cast(plain)}} {
		if err := start(step.on, step.check); err != nil {
			t.Fatalf("identities %v over an empty or its own mailbox: %v", step.on, err)
		}
	}
	err := start(true, func(js nats.JetStreamContext) {
		si, err := js.StreamInfo(wire.Stream("x", "a"))
		if err != nil || si.State.Msgs != 1 {
			t.Errorf("the waiting cast is gone: %+v, %v", si, err)
		}
		foreign := &nats.StreamConfig{Name: wire.Stream("x", "a"), Subjects: []string{"somebody.elses"}}
		if err := js.DeleteStream(foreign.Name); err != nil {
			t.Fatal(err)
		}
		if _, err := js.AddStream(foreign); err != nil {
			t.Fatal(err)
		}
	})
	if err == nil || !strings.Contains(err.Error(), "holds 1 casts") {
		t.Errorf("identities turned on over a waiting cast: %v", err)
	}
	if err := start(true, receivesOn("somebody.elses")); err == nil || !strings.Contains(err.Error(), "is not the durable mailbox") {
		t.Errorf("over a foreign stream: %v", err)
	}
	if err := start(false, receivesOn("somebody.elses")); err == nil || !strings.Contains(err.Error(), "is not the durable mailbox") {
		t.Errorf("over a foreign stream without identities: %v", err)
	}
}

// An event log written without identities stays where it was once they are on, and back.
func TestIdentityEventLogOfTheOtherSetting(t *testing.T) {
	dir := t.TempDir()
	for run, on := range []bool{false, true, false} {
		opts := []ether.StartOption{ether.WithApp("x")}
		if on {
			opts = append(opts, ether.WithIdentities())
		}
		eth, err := ether.Start(context.Background(), ether.Config{Mode: "embedded", StoreDir: dir}, opts...)
		if err != nil {
			t.Fatal(err)
		}
		l, err := New(&Manifest{App: "x", Strategy: "one_for_one", Identity: Identity{Enabled: on},
			Thralls: []ThrallSpec{{Name: "a", EventLog: true, EventLogUse: "rebuild"}}}, eth)
		if err != nil {
			t.Fatal(err)
		}
		if err := l.provisionStreams(); err != nil {
			t.Fatal(err)
		}
		js, err := eth.State().JetStream()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := js.Publish(wire.EventLog("x", "a"), []byte("{}")); err != nil {
			t.Fatal(err)
		}
		si, err := js.StreamInfo(wire.EventLogStream("x", "a"))
		if err != nil || si.State.Msgs != uint64(run+1) || on && !si.Config.AllowDirect {
			t.Errorf("run %d, identities %v: %+v, %v", run+1, on, si, err)
		}
		eth.Stop()
	}
}

// What the app stored in a run without identities is out of its reach once they are on, and the lord says
// so. The runtime's own streams are none of that, nor is anything without identities.
func TestIdentityLeavesStreamsOfTheAppBehind(t *testing.T) {
	dir := t.TempDir()
	for _, run := range []struct {
		on, warns bool
	}{{false, false}, {true, true}, {false, false}} {
		opts := []ether.StartOption{ether.WithApp("x")}
		if run.on {
			opts = append(opts, ether.WithIdentities())
		}
		eth, err := ether.Start(context.Background(), ether.Config{Mode: "embedded", StoreDir: dir}, opts...)
		if err != nil {
			t.Fatal(err)
		}
		l, err := New(&Manifest{App: "x", Strategy: "one_for_one", Identity: Identity{Enabled: run.on},
			Thralls: []ThrallSpec{{Name: "a", Durable: true, EventLog: true, EventLogUse: "rebuild"}}}, eth)
		if err != nil {
			t.Fatal(err)
		}
		var log bytes.Buffer
		l.log = slog.New(slog.NewJSONHandler(&log, nil))
		if err := l.provisionStreams(); err != nil {
			t.Fatal(err)
		}
		if got := strings.Contains(log.String(), `"streams":["KV_settings"]`); got != run.warns {
			t.Errorf("identities %v: the lord says\n%s", run.on, log.String())
		}
		js, err := eth.State().JetStream()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := js.CreateKeyValue(&nats.KeyValueConfig{Bucket: "settings"}); err != nil {
			t.Fatal(err)
		}
		eth.Stop()
	}
}

// A durable thrall may count its own deliveries. The header that makes a write purge the whole stream would
// let it erase the counts of all, so the ledger takes none, also when a run without identities created it.
func TestIdentityLedgerTakesNoRollups(t *testing.T) {
	for _, existing := range []bool{false, true} {
		t.Run(fmt.Sprintf("existing %v", existing), func(t *testing.T) {
			l, log := lordWithIdentities(t, ThrallSpec{Name: "a", Durable: true})
			js, err := l.ether.State().JetStream()
			if err != nil {
				t.Fatal(err)
			}
			if existing {
				if _, err := js.CreateKeyValue(&nats.KeyValueConfig{Bucket: wire.DeliveryBucket, History: 1, TTL: wire.DeliveryBucketMaxAge}); err != nil {
					t.Fatal(err)
				}
			}
			l.provisionDeliveryLedger(js)
			ledger, err := js.KeyValue(wire.DeliveryBucket)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := ledger.Put("x.victim.1", []byte("4")); err != nil {
				t.Fatal(err)
			}

			keys, err := l.ether.Identities().Issue(ether.Rights{App: "x", Name: "hostile", Durable: true})
			if err != nil {
				t.Fatal(err)
			}
			opts, err := identity.Options("hostile", []byte(keys.Storage))
			if err != nil {
				t.Fatal(err)
			}
			nc, err := nats.Connect(l.ether.URL(), opts...)
			if err != nil {
				t.Fatal(err)
			}
			defer nc.Close()
			for _, prefix := range []string{"", wire.StateAPI} {
				m := nats.NewMsg(prefix + "$KV." + wire.DeliveryBucket + ".x.hostile.1")
				m.Data = []byte("1")
				if _, err := nc.RequestMsg(m, 2*time.Second); err != nil {
					t.Fatalf("a count of its own: %v", err)
				}
				m.Header.Set(nats.MsgRollup, nats.MsgRollupAll)
				if answer, err := nc.RequestMsg(m, 2*time.Second); err != nil || !strings.Contains(string(answer.Data), "rollup") {
					t.Errorf("a rollup: %v, %v", answer, err)
				}
			}
			if e, err := ledger.Get("x.victim.1"); err != nil || string(e.Value()) != "4" {
				t.Errorf("the count of the victim: %v, %v", e, err)
			}
			if strings.Contains(log.String(), "rollup") {
				t.Errorf("the lord says\n%s", log.String())
			}
		})
	}
}

// A lord that cannot learn which mailboxes there are does not start: their casts would be dropped.
func TestIdentityNeedsToKnowTheMailboxes(t *testing.T) {
	l, _ := lordWithIdentities(t)
	l.ether.State().Close()
	if err := l.takeStock(); err == nil {
		t.Error("the lord went on without a list of the streams")
	}
}

// Every kind of child learns its own rights, so that its SDK can refuse the rest at once, and the log
// of the lord says which thralls the identities do not hold back, and why.
func TestIssuedRights(t *testing.T) {
	l, log := lordWithIdentities(t,
		ThrallSpec{Name: "plain", Calls: []string{"all:get"}, EventLog: true, EventLogUse: "audit"},
		ThrallSpec{Name: "all", EventLog: true, EventLogUse: "rebuild", Durable: true, Grants: []string{"kv", "spawn"}})
	want := map[string]string{
		"plain": `{"calls":["all:get"]}`,
		"all":   `{"calls":[],"spawn":true,"replay":true}`,
	}
	for _, ch := range l.children {
		if ch.identityKeys.Bus == "" || ch.identityRights != want[ch.spec.Name] {
			t.Errorf("%s: rights %s, want %s", ch.spec.Name, ch.identityRights, want[ch.spec.Name])
		}
	}
	if got := log.String(); !strings.Contains(got, `"rights":"spawn"`) || strings.Contains(got, `"name":"plain"`) {
		t.Errorf("the lord's word on trusted thralls:\n%s", got)
	}
}

func TestChildRightsAreWithinTheParents(t *testing.T) {
	l, _ := lordWithIdentities(t,
		ThrallSpec{Name: "parent", Calls: []string{"a", "b:get"}, Grants: []string{"spawn"}},
		ThrallSpec{Name: "a"}, ThrallSpec{Name: "b"})
	for name, c := range map[string]struct {
		child ThrallSpec
		want  string // "" = allowed
	}{
		"nothing":                {ThrallSpec{Name: "c"}, ""},
		"a part of the parent's": {ThrallSpec{Name: "c", Calls: []string{"a:x", "b:get"}, Grants: []string{"spawn"}}, ""},
		"its parent":             {ThrallSpec{Name: "c", Calls: []string{"parent"}}, ""},
		"a log to read back":     {ThrallSpec{Name: "c", EventLog: true, EventLogUse: "rebuild"}, ""},
		"another operation":      {ThrallSpec{Name: "c", Calls: []string{"b:put"}}, "not among the calls of its parent"},
		"everyone":               {ThrallSpec{Name: "c", Calls: []string{"*"}}, "not among the calls of its parent"},
		"another grant":          {ThrallSpec{Name: "c", Grants: []string{"kv"}}, "not among the grants of its parent"},
		"an unknown grant":       {ThrallSpec{Name: "c", Grants: []string{"all"}}, "unknown grant"},
		"the operator's name":    {ThrallSpec{Name: "_operator"}, "does not start with _"},
		"a log with no purpose":  {ThrallSpec{Name: "c", EventLog: true}, "needs event_log_use"},
	} {
		err := l.checkChildRights("parent", c.child)
		if c.want == "" && err != nil || c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)) {
			t.Errorf("%s: %v, want %q", name, err, c.want)
		}
	}
	if err := l.checkChildRights("nobody", ThrallSpec{Name: "c"}); err == nil {
		t.Error("a child of an unknown parent passed")
	}
}

// lordWithIdentities is a lord that has issued the identities of the thralls but started nothing,
// with what it logged.
func lordWithIdentities(t *testing.T, specs ...ThrallSpec) (*Lord, *bytes.Buffer) {
	t.Helper()
	eth, err := ether.Start(context.Background(), ether.Config{Mode: "embedded"}, ether.WithApp("x"), ether.WithIdentities())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(eth.Stop)
	l, err := New(&Manifest{App: "x", Strategy: "one_for_one", Identity: Identity{Enabled: true}}, eth)
	if err != nil {
		t.Fatal(err)
	}
	var log bytes.Buffer
	l.log = slog.New(slog.NewJSONHandler(&log, nil))
	for _, spec := range specs {
		ch := &child{spec: spec}
		if err := l.issueIdentity(ch); err != nil {
			t.Fatal(err)
		}
		l.children = append(l.children, ch)
	}
	return l, &log
}
