package lord

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/ether"
	"github.com/hamicek/aether/internal/natstest"
	"github.com/hamicek/aether/internal/registry"
	"github.com/hamicek/aether/internal/wire"
)

// securityTier is how an embedded bus secured by [nats.security] authenticates its clients.
type securityTier string

const (
	// tierSimple is one shared nkey seed with full rights for every client.
	tierSimple securityTier = "simple"
	// tierLeastPrivilege is one nkey seed per role (lord, thrall, operator), each with a
	// role-scoped permission set the server checks on every message.
	tierLeastPrivilege securityTier = "least-privilege"
)

// freeLoopbackPort reserves and releases a loopback TCP port, for a secured bus's concrete bind.
func freeLoopbackPort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// startEmbeddedSecured starts an embedded bus secured by [nats.security] in the given tier
// (networked bind + server TLS + nkeys), so a test exercises the real secured server: in the
// least-privilege tier role permissions are checked on every message, and the options set can be
// rebuilt for rotation. It returns the ether (connected as the lord), the matching Config, which the
// caller also puts on the manifest so the lord injects the thrall identity into thralls, and the
// seed a thrall authenticates with in that tier, so a test can join the bus as a thrall.
func startEmbeddedSecured(t *testing.T, tier securityTier) (eth *ether.Ether, cfg ether.Config, thrallSeed string) {
	t.Helper()
	sec := &ether.Security{Listen: fmt.Sprintf("127.0.0.1:%d", freeLoopbackPort(t))}
	switch tier {
	case tierSimple:
		sec.TLSCert, sec.TLSKey, sec.CA, sec.NkeySeed = natstest.Files(t)
		thrallSeed = sec.NkeySeed
	case tierLeastPrivilege:
		sec.TLSCert, sec.TLSKey, sec.CA, sec.LordNkey, sec.ThrallNkey, sec.OperatorNkey = natstest.RoleFiles(t)
		thrallSeed = sec.ThrallNkey
	default:
		t.Fatalf("unknown security tier %q", tier)
	}
	cfg = ether.Config{Mode: "embedded", StoreDir: t.TempDir(), Security: sec}
	eth, err := ether.Start(context.Background(), cfg)
	if err != nil {
		t.Fatalf("secured embedded ether (%s tier): %v", tier, err)
	}
	t.Cleanup(eth.Stop)
	return eth, cfg, thrallSeed
}

// connectAsThrall joins the secured bus with a thrall's identity: the CA of the security block and
// the thrall seed of the tier. It is what a thrall's own connection looks like, so the requests it
// sends pass the same permission checks a thrall's would.
func connectAsThrall(t *testing.T, eth *ether.Ether, cfg ether.Config, thrallSeed string) *nats.Conn {
	t.Helper()
	opts, err := ether.ClientOptions(cfg.Security.CA, thrallSeed)
	if err != nil {
		t.Fatalf("thrall client options: %v", err)
	}
	nc, err := nats.Connect(eth.URL(), opts...)
	if err != nil {
		t.Fatalf("connect as thrall: %v", err)
	}
	t.Cleanup(nc.Close)
	return nc
}

// securedEther connects the lord's system connection to a secured bus.
func securedEther(t *testing.T, sec natstest.Secured) *ether.Ether {
	t.Helper()
	eth, err := ether.Start(context.Background(), ether.Config{
		Mode: "external",
		URL:  sec.URL,
		TLS:  ether.TLS{CA: sec.CAFile},
		Auth: ether.Auth{NkeySeed: sec.SeedFile},
	})
	if err != nil {
		t.Fatalf("secured ether: %v", err)
	}
	t.Cleanup(eth.Stop)
	return eth
}

// securedManifest carries the CA/seed in its [nats] config, so the lord injects them
// into thralls.
func securedManifest(t *testing.T, app string, sec natstest.Secured, specs ...ThrallSpec) *Manifest {
	t.Helper()
	cmd := probeCmd(t)
	for i := range specs {
		specs[i].Cmd = cmd
	}
	return &Manifest{
		App:      app,
		Strategy: "one_for_one",
		Thralls:  specs,
		Nats: ether.Config{
			Mode: "external",
			URL:  sec.URL,
			TLS:  ether.TLS{CA: sec.CAFile},
			Auth: ether.Auth{NkeySeed: sec.SeedFile},
		},
	}
}

// TestSecuredThrallConnects proves the lord injects the credentials and the Go SDK
// thrall uses them to join a secured bus, with call/cast working end to end.
func TestSecuredThrallConnects(t *testing.T) {
	const app = "sec"
	sec := natstest.SecuredServer(t)
	eth := securedEther(t, sec)
	startLord(t, eth, securedManifest(t, app, sec, spec("probe", "permanent", "local")))
	nc := eth.Conn()

	waitReady(t, eth, "probe")
	if got := callInt(t, nc, app, "probe", "get"); got != 0 {
		t.Fatalf("call over the secured bus: got %d, want 0", got)
	}
	cast(t, nc, app, "probe", "inc")
	waitFor(t, 2*time.Second, "cast applied over the secured bus", func() bool {
		v, ok := tryCallInt(nc, app, "probe", "get")
		return ok && v == 1
	})
}

// TestThrallWithoutCredentialsCannotJoinSecuredBus is the negative control: with no
// security block in the manifest the lord injects nothing, so the thrall cannot
// authenticate to the secured bus and never registers. `temporary` keeps it from
// restart-storming after the failed connect.
func TestThrallWithoutCredentialsCannotJoinSecuredBus(t *testing.T) {
	const app = "sec"
	sec := natstest.SecuredServer(t)
	eth := securedEther(t, sec)

	m := &Manifest{
		App:      app,
		Strategy: "one_for_one",
		Thralls:  []ThrallSpec{spec("probe", "temporary", "local")},
	}
	m.Thralls[0].Cmd = probeCmd(t)
	startLord(t, eth, m)

	if readyWithin(t, eth, "probe", 2*time.Second) {
		t.Fatal("probe joined the secured bus without credentials")
	}
}

// TestDynamicChildJoinsSecuredBus proves a child started at runtime joins an embedded bus secured
// by [nats.security], in both tiers: a thrall asks the lord for the child, the child connects with
// the credentials the lord injected, beats its heartbeat (it turns ready in the registry) and
// answers a call. Without the thrall credentials the child cannot authenticate and never turns
// ready, which TestThrallWithoutCredentialsCannotJoinSecuredBus shows for a manifest thrall.
func TestDynamicChildJoinsSecuredBus(t *testing.T) {
	for _, tier := range []securityTier{tierLeastPrivilege, tierSimple} {
		t.Run(string(tier), func(t *testing.T) {
			const app = "sec"
			eth, cfg, thrallSeed := startEmbeddedSecured(t, tier)
			m := manifest(t, app, "one_for_one", spec("static", "permanent", "local"))
			m.Nats = cfg
			startLord(t, eth, m)
			waitReady(t, eth, "static")

			// The spawn comes from a thrall's identity, as ctx.StartChild would send it, so in the
			// least-privilege tier it also proves the thrall role may drive LordCtl.
			nc := connectAsThrall(t, eth, cfg, thrallSeed)
			reply := spawnDynamic(t, nc, wire.SpawnSpec{Name: "dyn", Cmd: probeCmd(t), Restart: "permanent"})
			if reply.Status != "ok" {
				t.Fatalf("spawn reply status = %q, want ok (err=%+v)", reply.Status, reply.Error)
			}
			waitReady(t, eth, "dyn")
			if _, ok := tryCallInt(nc, app, "dyn", "pid"); !ok {
				t.Fatal("runtime child does not answer a call over the secured bus")
			}
		})
	}
}

// readyWithin polls the registry and reports whether name becomes ready within d.
func readyWithin(t *testing.T, eth *ether.Ether, name string, d time.Duration) bool {
	t.Helper()
	reg, err := registry.Open(eth.State())
	if err != nil {
		t.Fatalf("registry.Open: %v", err)
	}
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		e, ok, err := reg.Get(name)
		if err == nil && ok && e.Status == "ready" && e.PID > 0 {
			return true
		}
		time.Sleep(50 * time.Millisecond)
	}
	return false
}
