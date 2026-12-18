package identity

import (
	"errors"
	"os"
	"testing"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"

	"github.com/hamicek/aether/internal/wire"
)

// startedAs puts this process in the place of a thrall "me" of the app "app" with the given rights and
// returns a connection as its SDK would open it. Nothing here talks to a server.
func startedAs(t *testing.T, rights string) *nats.Conn {
	t.Helper()
	kp, err := nkeys.CreateUser()
	if err != nil {
		t.Fatal(err)
	}
	seed, err := kp.Seed()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("AETHER_APP", "app")
	t.Setenv("AETHER_NAME", "me")
	t.Setenv(wire.EnvNkey, string(seed))
	t.Setenv(wire.EnvRights, rights)
	t.Cleanup(func() { own.Store(nil) })
	opts, err := FromEnv()
	if err != nil {
		t.Fatal(err)
	}
	return connWith(t, opts)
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
	opts, err := FromEnv()
	if opts != nil || err != nil {
		t.Fatalf("FromEnv = %v, %v", opts, err)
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
	startedAs(t, `{"calls":[]}`)
	if _, ok := os.LookupEnv(wire.EnvNkey); ok {
		t.Error("the key stays in the environment, where the programs the thrall starts inherit it")
	}
}

func TestFromEnvRefusesWhatItCannotRead(t *testing.T) {
	for what, env := range map[string][2]string{
		"a broken key":  {"SUnot-a-seed", `{"calls":[]}`},
		"no rights":     {"SUnot-a-seed", ""},
		"a broken rule": {"SUnot-a-seed", `{"calls":["a b"]}`},
	} {
		t.Setenv(wire.EnvNkey, env[0])
		t.Setenv(wire.EnvRights, env[1])
		if _, err := FromEnv(); err == nil {
			t.Errorf("%s passed", what)
		}
	}
}
