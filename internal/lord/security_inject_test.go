package lord

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hamicek/aether/internal/ether"
	"github.com/hamicek/aether/internal/wire"
)

// TestLordInjectsSecurityCredentials proves the lord sources a thrall's bus credentials from the
// active [nats.security] block (not the client-side tls/auth fields) and passes them on as env
// paths, so a secured embedded server and its thralls authenticate with the same identity.
func TestLordInjectsSecurityCredentials(t *testing.T) {
	eth := startEmbedded(t)
	m := &Manifest{
		App:      "sec",
		Strategy: "one_for_one",
		Nats: ether.Config{Mode: "embedded", Security: &ether.Security{
			Listen: "0.0.0.0:4222", TLSCert: "server.pem", TLSKey: "server-key.pem", CA: "ca.pem", NkeySeed: "user.nk",
		}},
		Thralls: []ThrallSpec{{Name: "worker", Cmd: "true", Restart: "permanent", Scope: "local"}},
	}
	l, err := New(m, eth)
	if err != nil {
		t.Fatalf("lord.New: %v", err)
	}

	var c *child
	for _, ch := range l.children {
		if ch.spec.Name == "worker" {
			c = ch
		}
	}
	if c == nil {
		t.Fatalf("worker child not found")
	}
	if c.caPath != "ca.pem" || c.nkeySeed != "user.nk" {
		t.Fatalf("child credentials = (%q, %q), want (ca.pem, user.nk)", c.caPath, c.nkeySeed)
	}

	env := strings.Join(c.env(), "\n")
	for _, want := range []string{"AETHER_NATS_CA=ca.pem", "AETHER_NATS_NKEY_SEED=user.nk"} {
		if !strings.Contains(env, want) {
			t.Fatalf("thrall env missing %q", want)
		}
	}
}

// TestLordInjectsThrallRole proves that in the least-privilege tier the lord injects the THRALL
// seed into a thrall - never the lord identity - so a thrall runs with thrall-scoped permissions.
func TestLordInjectsThrallRole(t *testing.T) {
	eth := startEmbedded(t)
	m := &Manifest{
		App:      "sec",
		Strategy: "one_for_one",
		Nats: ether.Config{Mode: "embedded", Security: &ether.Security{
			Listen: "0.0.0.0:4222", TLSCert: "server.pem", TLSKey: "server-key.pem", CA: "ca.pem",
			LordNkey: "lord.nk", ThrallNkey: "thrall.nk", OperatorNkey: "operator.nk",
		}},
		Thralls: []ThrallSpec{{Name: "worker", Cmd: "true", Restart: "permanent", Scope: "local"}},
	}
	l, err := New(m, eth)
	if err != nil {
		t.Fatalf("lord.New: %v", err)
	}
	var c *child
	for _, ch := range l.children {
		if ch.spec.Name == "worker" {
			c = ch
		}
	}
	if c == nil {
		t.Fatalf("worker child not found")
	}
	if c.nkeySeed != "thrall.nk" {
		t.Fatalf("thrall got seed %q, want thrall.nk (never lord.nk)", c.nkeySeed)
	}
}

// TestLordInjectsThrallCredentialsIntoRuntimeChild proves a child started at runtime (StartChild)
// receives exactly the bus credentials a manifest thrall does, however the bus is secured. Both
// children are shell commands that record the CA and seed paths found in their environment, so
// the test checks what the spawned process actually got, not just the lord's bookkeeping. The bus
// itself is unsecured: only the manifest's [nats] block decides what the lord injects, and this
// keeps the test about injection (TestDynamicChildJoinsSecuredBus covers a real secured server).
func TestLordInjectsThrallCredentialsIntoRuntimeChild(t *testing.T) {
	cases := []struct {
		name     string
		nats     ether.Config
		wantCA   string
		wantSeed string
	}{
		{
			name: "security role tier",
			nats: ether.Config{Mode: "embedded", Security: &ether.Security{
				Listen: "0.0.0.0:4222", TLSCert: "server.pem", TLSKey: "server-key.pem", CA: "ca.pem",
				LordNkey: "lord.nk", ThrallNkey: "thrall.nk", OperatorNkey: "operator.nk",
			}},
			wantCA: "ca.pem", wantSeed: "thrall.nk",
		},
		{
			name: "security simple tier",
			nats: ether.Config{Mode: "embedded", Security: &ether.Security{
				Listen: "0.0.0.0:4222", TLSCert: "server.pem", TLSKey: "server-key.pem", CA: "ca.pem", NkeySeed: "user.nk",
			}},
			wantCA: "ca.pem", wantSeed: "user.nk",
		},
		{
			name: "external tls and auth",
			nats: ether.Config{Mode: "external", URL: "nats://127.0.0.1:4222",
				TLS: ether.TLS{CA: "ext-ca.pem"}, Auth: ether.Auth{NkeySeed: "ext.nk"}},
			wantCA: "ext-ca.pem", wantSeed: "ext.nk",
		},
		{
			name: "unsecured embedded",
			nats: ether.Config{Mode: "embedded"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			eth := startEmbedded(t)
			dir := t.TempDir()
			m := &Manifest{
				App:      "sec",
				Strategy: "one_for_one",
				Nats:     tc.nats,
				Thralls: []ThrallSpec{{Name: "static", Cmd: recordCredentialsCmd(dir, "static"),
					Restart: "temporary", Scope: "local"}},
			}
			startLord(t, eth, m)

			reply := spawnDynamic(t, eth.Conn(), wire.SpawnSpec{Name: "dyn", Cmd: recordCredentialsCmd(dir, "dyn"),
				Restart: "temporary"})
			if reply.Status != "ok" {
				t.Fatalf("spawn reply status = %q, want ok (err=%+v)", reply.Status, reply.Error)
			}

			want := recordedCredentials{ca: tc.wantCA, seed: tc.wantSeed}
			static := readRecordedCredentials(t, dir, "static")
			if static != want {
				t.Fatalf("manifest thrall got %+v, want %+v", static, want)
			}
			if dyn := readRecordedCredentials(t, dir, "dyn"); dyn != static {
				t.Fatalf("runtime child got %+v, manifest thrall got %+v; they must match", dyn, static)
			}
		})
	}
}

// recordedCredentials is the pair of credential paths a child found in its environment.
type recordedCredentials struct{ ca, seed string }

// recordCredentialsCmd is a child command that writes the injected CA and seed paths to
// dir/name and exits. It writes a temporary file and renames it, so a reader never sees a
// half-written record.
func recordCredentialsCmd(dir, name string) string {
	out := filepath.Join(dir, name)
	return fmt.Sprintf(`printf '%%s\n%%s\n' "$AETHER_NATS_CA" "$AETHER_NATS_NKEY_SEED" > '%s.tmp' && mv '%s.tmp' '%s'`,
		out, out, out)
}

// readRecordedCredentials waits for the record recordCredentialsCmd writes for name and parses it.
func readRecordedCredentials(t *testing.T, dir, name string) recordedCredentials {
	t.Helper()
	path := filepath.Join(dir, name)
	var data []byte
	waitFor(t, 5*time.Second, "credentials recorded by "+name, func() bool {
		var err error
		data, err = os.ReadFile(path)
		return err == nil
	})
	lines := strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("%s recorded %q, want two lines (CA, seed)", name, data)
	}
	return recordedCredentials{ca: lines[0], seed: lines[1]}
}
