package lord

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hamicek/aether/internal/ether"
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
	if got := count(&child{app: "x", identitySeed: "s", identityRights: "{}"}); got != 2 {
		t.Errorf("%d identity variables, want the key and the rights", got)
	}
}

// Turning identities on over an app that ran without them would leave its durable mailboxes
// listening on the old subject, where no cast arrives any more.
func TestIdentityRefusesAMailboxOfTheOtherSetting(t *testing.T) {
	dir := t.TempDir()
	start := func(on bool) error {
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
		return l.provisionStreams()
	}
	if err := start(false); err != nil {
		t.Fatal(err)
	}
	if err := start(false); err != nil {
		t.Errorf("the same setting again: %v", err)
	}
	if err := start(true); err == nil || !strings.Contains(err.Error(), "other setting of [identity]") {
		t.Errorf("identities turned on: %v", err)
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
		if ch.identitySeed == "" || ch.identityRights != want[ch.spec.Name] {
			t.Errorf("%s: rights %s, want %s", ch.spec.Name, ch.identityRights, want[ch.spec.Name])
		}
	}
	if got := log.String(); !strings.Contains(got, `"rights":"replay, durable, kv, spawn"`) || strings.Contains(got, `"name":"plain"`) {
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
