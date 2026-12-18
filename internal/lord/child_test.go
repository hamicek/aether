package lord

import (
	"strings"
	"testing"

	"github.com/hamicek/aether/internal/obs"
	"github.com/hamicek/aether/internal/singleton"
	"github.com/hamicek/aether/internal/wire"
)

func envValue(env []string, key string) (string, bool) {
	for _, e := range env {
		if k, v, ok := strings.Cut(e, "="); ok && k == key {
			return v, true
		}
	}
	return "", false
}

func TestChildEnvBase(t *testing.T) {
	c := &child{
		spec:    ThrallSpec{Name: "worker", Cmd: "run"},
		natsURL: "nats://127.0.0.1:4222",
		app:     "counter",
	}
	env := c.env()
	for k, want := range map[string]string{
		"AETHER_NATS_URL": "nats://127.0.0.1:4222",
		"AETHER_APP":      "counter",
		"AETHER_NAME":     "worker",
	} {
		if got, ok := envValue(env, k); !ok || got != want {
			t.Errorf("env[%q] = %q (present=%v), want %q", k, got, ok, want)
		}
	}
	// A non-durable child must not carry the durable flag.
	if _, ok := envValue(env, "AETHER_DURABLE"); ok {
		t.Error("non-durable child should not set AETHER_DURABLE")
	}
}

// TestChildEnvMarksOnlyRuntimeChildren: AETHER_DYNAMIC tells a launcher that the thrall's name was
// chosen by a spawn request. The mark is the lord's own statement, so a value the lord inherited must
// not reach a thrall of the manifest.
func TestChildEnvMarksOnlyRuntimeChildren(t *testing.T) {
	for _, inherited := range []string{"", "1", "0"} {
		t.Run("inherited="+inherited, func(t *testing.T) {
			if inherited != "" {
				t.Setenv(wire.EnvDynamic, inherited)
			}
			fromManifest := &child{spec: ThrallSpec{Name: "w", Cmd: "run"}}
			if got, ok := envValue(fromManifest.env(), wire.EnvDynamic); ok {
				t.Errorf("a manifest thrall carries %s=%q, want it absent", wire.EnvDynamic, got)
			}
			runtimeChild := &child{spec: ThrallSpec{Name: "w", Cmd: "run"}, dynamic: true}
			if got, ok := envValue(runtimeChild.env(), wire.EnvDynamic); !ok || got != "1" {
				t.Errorf("a runtime child carries %s=%q (present=%v), want 1", wire.EnvDynamic, got, ok)
			}
		})
	}
}

func TestChildEnvInheritsLogConfig(t *testing.T) {
	t.Setenv(obs.EnvLogLevel, "debug")
	t.Setenv(obs.EnvLogFormat, "json")

	c := &child{spec: ThrallSpec{Name: "w", Cmd: "run"}, app: "a"}
	env := c.env()

	if got, ok := envValue(env, obs.EnvLogLevel); !ok || got != "debug" {
		t.Errorf("thrall did not inherit %s: got %q (present=%v)", obs.EnvLogLevel, got, ok)
	}
	if got, ok := envValue(env, obs.EnvLogFormat); !ok || got != "json" {
		t.Errorf("thrall did not inherit %s: got %q (present=%v)", obs.EnvLogFormat, got, ok)
	}
}

func TestChildEnvSingletonFencing(t *testing.T) {
	c := &child{
		spec:           ThrallSpec{Name: "single", Cmd: "run"},
		app:            "a",
		singletonKey:   "single",
		singletonEpoch: 42,
	}
	env := c.env()
	for k, want := range map[string]string{
		"AETHER_SINGLETON_BUCKET": singleton.Bucket,
		"AETHER_SINGLETON_KEY":    "single",
		"AETHER_SINGLETON_EPOCH":  "42",
	} {
		if got, ok := envValue(env, k); !ok || got != want {
			t.Errorf("env[%q] = %q (present=%v), want %q", k, got, ok, want)
		}
	}
}

func TestChildEnvNonSingletonHasNoFencing(t *testing.T) {
	c := &child{spec: ThrallSpec{Name: "worker", Cmd: "run"}, app: "a"}
	env := c.env()
	for _, k := range []string{"AETHER_SINGLETON_BUCKET", "AETHER_SINGLETON_KEY", "AETHER_SINGLETON_EPOCH"} {
		if _, ok := envValue(env, k); ok {
			t.Errorf("a non-singleton child must not carry %s", k)
		}
	}
}

func boolPtr(b bool) *bool { return &b }

// TestChildEnvLordFencingDefault: a thrall without an explicit fencing field carries the
// lord-liveness token (fencing is on by default).
func TestChildEnvLordFencingDefault(t *testing.T) {
	c := &child{spec: ThrallSpec{Name: "w", Cmd: "run"}, app: "a", lordKey: "a", lordEpoch: 7}
	if got, ok := envValue(c.env(), "AETHER_LORD_EPOCH"); !ok || got != "7" {
		t.Errorf("a default thrall must carry lord-liveness fencing: AETHER_LORD_EPOCH=%q present=%v", got, ok)
	}
}

// TestChildEnvFencingOptOut: fencing = false withholds the lord-liveness token (so the SDK's
// fencing loop is a no-op and the thrall does not self-exit on a lost lease), but singleton
// fencing is a separate mechanism and stays.
func TestChildEnvFencingOptOut(t *testing.T) {
	c := &child{
		spec:           ThrallSpec{Name: "poller", Cmd: "run", Fencing: boolPtr(false)},
		app:            "a",
		lordKey:        "a",
		lordEpoch:      7,
		singletonKey:   "poller",
		singletonEpoch: 42,
	}
	env := c.env()
	for _, k := range []string{"AETHER_LORD_BUCKET", "AETHER_LORD_KEY", "AETHER_LORD_EPOCH"} {
		if _, ok := envValue(env, k); ok {
			t.Errorf("fencing = false must withhold %s", k)
		}
	}
	if _, ok := envValue(env, "AETHER_SINGLETON_EPOCH"); !ok {
		t.Error("fencing = false must not disable singleton fencing (a separate mechanism)")
	}
}

// TestChildEnvFencingExplicitTrue: fencing = true is the same as the default (token present).
func TestChildEnvFencingExplicitTrue(t *testing.T) {
	c := &child{spec: ThrallSpec{Name: "w", Cmd: "run", Fencing: boolPtr(true)}, app: "a", lordKey: "a", lordEpoch: 7}
	if _, ok := envValue(c.env(), "AETHER_LORD_EPOCH"); !ok {
		t.Error("fencing = true must carry lord-liveness fencing")
	}
}

// lastEnvValue returns the last value of key in env: exec uses the last one when a key repeats, so
// this is the value the thrall process actually sees.
func lastEnvValue(env []string, key string) (string, bool) {
	for i := len(env) - 1; i >= 0; i-- {
		if k, v, ok := strings.Cut(env[i], "="); ok && k == key {
			return v, true
		}
	}
	return "", false
}

// TestChildEnvMailboxLimits: the mailbox limits and the poison threshold the manifest sets reach
// the thrall as AETHER_MAILBOX_MAX, AETHER_MAILBOX_MAX_BYTES and AETHER_MAX_DELIVER.
func TestChildEnvMailboxLimits(t *testing.T) {
	for _, tc := range []struct {
		spec ThrallSpec
		want map[string]string
	}{
		{ThrallSpec{MailboxMax: 100, MailboxMaxBytes: 1 << 20, MaxDeliver: 3},
			map[string]string{wire.EnvMailboxMax: "100", wire.EnvMailboxMaxBytes: "1048576", wire.EnvMaxDeliver: "3"}},
		// The smallest values that can be set are set too: 1 is a limit, only 0 means "not set".
		{ThrallSpec{MailboxMax: 1, MailboxMaxBytes: 1, MaxDeliver: 1},
			map[string]string{wire.EnvMailboxMax: "1", wire.EnvMailboxMaxBytes: "1", wire.EnvMaxDeliver: "1"}},
	} {
		spec := tc.spec
		spec.Name, spec.Cmd, spec.Durable = "w", "run", true
		env := (&child{spec: spec, app: "a"}).env()
		for k, want := range tc.want {
			if got, ok := lastEnvValue(env, k); !ok || got != want {
				t.Errorf("env[%q] = %q (present=%v), want %q", k, got, ok, want)
			}
		}
	}
}

// TestChildEnvMailboxLimitsUnset: an unset limit is not injected, so the thrall keeps what it
// inherits from the lord's environment (the node's default), and only that one value.
func TestChildEnvMailboxLimitsUnset(t *testing.T) {
	t.Setenv(wire.EnvMailboxMax, "500")
	c := &child{spec: ThrallSpec{Name: "w", Cmd: "run"}, app: "a"}
	env := c.env()

	var seen []string
	for _, e := range env {
		if k, v, _ := strings.Cut(e, "="); k == wire.EnvMailboxMax {
			seen = append(seen, v)
		}
	}
	if len(seen) != 1 || seen[0] != "500" {
		t.Errorf("%s values = %v, want only the inherited 500", wire.EnvMailboxMax, seen)
	}
	for _, k := range []string{wire.EnvMailboxMaxBytes, wire.EnvMaxDeliver} {
		if _, ok := envValue(env, k); ok {
			t.Errorf("an unset limit must not inject %s", k)
		}
	}
}

// TestChildEnvMailboxLimitsOverrideNode: a manifest value wins over the one the lord inherited, so
// a node-wide default can be tightened for a single thrall.
func TestChildEnvMailboxLimitsOverrideNode(t *testing.T) {
	t.Setenv(wire.EnvMailboxMax, "500")
	c := &child{spec: ThrallSpec{Name: "w", Cmd: "run", MailboxMax: 50}, app: "a"}
	if got, ok := lastEnvValue(c.env(), wire.EnvMailboxMax); !ok || got != "50" {
		t.Errorf("effective %s = %q (present=%v), want the manifest's 50", wire.EnvMailboxMax, got, ok)
	}
}
