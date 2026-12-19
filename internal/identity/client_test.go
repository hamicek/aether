package identity

import (
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"

	"github.com/hamicek/aether/internal/wire"
)

// startedAs puts this process in the place of a thrall "me" of the app "app" with the given rights and
// returns a connection as its SDK would open it. Nothing here talks to a server.
func startedAs(t *testing.T, rights string) *nats.Conn {
	t.Helper()
	t.Setenv("AETHER_APP", "app")
	t.Setenv("AETHER_NAME", "me")
	t.Setenv(wire.EnvNkey, newSeed(t))
	t.Setenv(wire.EnvRights, rights)
	t.Cleanup(func() { own.Store(nil) })
	c, err := FromEnv()
	if err != nil {
		t.Fatal(err)
	}
	return connWith(t, c.Bus)
}

func connWith(t *testing.T, opts []nats.Option) *nats.Conn {
	t.Helper()
	nc := &nats.Conn{Opts: nats.GetDefaultOptions()}
	for _, o := range opts {
		if err := o(&nc.Opts); err != nil {
			t.Fatal(err)
		}
	}
	return nc
}

func TestSubjectsFollowTheRights(t *testing.T) {
	nc := startedAs(t, `{"calls":["memory","registry:describe"]}`)
	if got := Of(nc); got != "me" {
		t.Fatalf("the connection belongs to %q", got)
	}
	if got, err := CallSubject(nc, "app", "memory", "find"); err != nil || got != wire.CallFrom("app", "memory", "me", "find") {
		t.Errorf("call: %q, %v", got, err)
	}
	if got, err := CastSubject(nc, "app", "registry", "describe"); err != nil || got != wire.CastFrom("app", "registry", "me", "describe") {
		t.Errorf("cast: %q, %v", got, err)
	}
	for _, c := range [][3]string{{"app", "registry", "drop"}, {"app", "console", "ask"}, {"other", "memory", "find"}} {
		if got, err := CallSubject(nc, c[0], c[1], c[2]); !errors.Is(err, ErrNotAllowed) {
			t.Errorf("call %v: %q, %v", c, got, err)
		}
		if got, err := CastSubject(nc, c[0], c[1], c[2]); !errors.Is(err, ErrNotAllowed) {
			t.Errorf("cast %v: %q, %v", c, got, err)
		}
	}
}

func TestSpawnAndReplayFollowTheRights(t *testing.T) {
	without := startedAs(t, `{"calls":[]}`)
	if err := MaySpawn(without); !errors.Is(err, ErrNotAllowed) {
		t.Errorf("spawn: %v", err)
	}
	if err := MayReplay(without); !errors.Is(err, ErrNotAllowed) {
		t.Errorf("replay: %v", err)
	}
	with := startedAs(t, `{"calls":[],"spawn":true,"replay":true}`)
	if err := errors.Join(MaySpawn(with), MayReplay(with)); err != nil {
		t.Error(err)
	}
}

// Without an identity nothing is refused and the subjects are the plain ones.
func TestNoIdentity(t *testing.T) {
	t.Setenv(wire.EnvNkey, "")
	c, err := FromEnv()
	if c != nil || err != nil {
		t.Fatalf("FromEnv = %v, %v", c, err)
	}
	nc := connWith(t, nil)
	if got, err := CallSubject(nc, "app", "memory", "find"); err != nil || got != wire.Call("app", "memory") {
		t.Errorf("call: %q, %v", got, err)
	}
	if got, err := CastSubject(nc, "other", "memory", "find"); err != nil || got != wire.Cast("other", "memory") {
		t.Errorf("cast: %q, %v", got, err)
	}
	if err := errors.Join(MaySpawn(nc), MayReplay(nc)); err != nil {
		t.Error(err)
	}
}

func TestFromEnvTakesTheKeyOut(t *testing.T) {
	t.Setenv(wire.EnvNkeyStorage, newSeed(t))
	t.Setenv(wire.EnvNkeyKV, newSeed(t))
	startedAs(t, `{"calls":[]}`)
	for _, env := range []string{wire.EnvNkey, wire.EnvNkeyStorage, wire.EnvNkeyKV} {
		if _, ok := os.LookupEnv(env); ok {
			t.Errorf("%s stays in the environment, where the programs the thrall starts inherit it", env)
		}
	}
}

func TestFromEnvRefusesWhatItCannotRead(t *testing.T) {
	const rights = `{"calls":[]}`
	for _, c := range []struct{ what, seed, rights, want string }{
		{"a broken key", "SUnot-a-seed", rights, "nkey seed"},
		{"no rights", newSeed(t), "", wire.EnvRights},
		{"a broken rule", newSeed(t), `{"calls":["a b"]}`, "does not name a thrall"},
	} {
		t.Setenv(wire.EnvNkey, c.seed)
		t.Setenv(wire.EnvRights, c.rights)
		if _, err := FromEnv(); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want %q", c.what, err, c.want)
		}
	}
}

func newSeed(t *testing.T) string {
	t.Helper()
	kp, err := nkeys.CreateUser()
	if err != nil {
		t.Fatal(err)
	}
	seed, err := kp.Seed()
	if err != nil {
		t.Fatal(err)
	}
	return string(seed)
}
