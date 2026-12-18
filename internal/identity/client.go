package identity

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync/atomic"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"

	"github.com/hamicek/aether/internal/wire"
)

// ErrNotAllowed is returned for what the manifest does not allow this thrall.
var ErrNotAllowed = errors.New("not allowed by the manifest")

// own is the identity this process was started with; nil without one.
var own atomic.Pointer[ownIdentity]

type ownIdentity struct {
	app    string
	name   string
	rights wire.Rights
	calls  []Rule // rights.Calls, parsed
}

// FromEnv returns the connect options of the identity the lord gave this process, nil when it gave
// none. It takes the key out of the environment, so programs the thrall starts do not inherit it.
func FromEnv() ([]nats.Option, error) {
	seed := os.Getenv(wire.EnvNkey)
	if seed == "" {
		return nil, nil
	}
	if err := os.Unsetenv(wire.EnvNkey); err != nil {
		return nil, fmt.Errorf("identity: %w", err)
	}
	var rights wire.Rights
	if err := json.Unmarshal([]byte(os.Getenv(wire.EnvRights)), &rights); err != nil {
		return nil, fmt.Errorf("identity: %s: %w", wire.EnvRights, err)
	}
	calls, err := ParseRules(rights.Calls)
	if err != nil {
		return nil, fmt.Errorf("identity: %w", err)
	}
	name := os.Getenv("AETHER_NAME")
	opts, err := Options(name, []byte(seed))
	if err != nil {
		return nil, err
	}
	own.Store(&ownIdentity{app: os.Getenv("AETHER_APP"), name: name, rights: rights, calls: calls})
	return opts, nil
}

// Options are the connect options of the identity caller, whose nkey seed is seed. Besides the
// credentials they set the identity's inbox prefix, which is also how Of knows the connection.
func Options(caller string, seed []byte) ([]nats.Option, error) {
	kp, err := nkeys.FromSeed(seed)
	if err != nil {
		return nil, fmt.Errorf("identity: nkey seed: %w", err)
	}
	pub, err := kp.PublicKey()
	if err != nil {
		return nil, fmt.Errorf("identity: nkey seed: %w", err)
	}
	return []nats.Option{nats.Nkey(pub, kp.Sign), nats.CustomInboxPrefix(wire.IdentityInbox(caller))}, nil
}

// Of returns the identity a connection was opened with, "" when identities are off.
func Of(nc *nats.Conn) string { return wire.CallerOfInbox(nc.Opts.InboxPrefix) }

// CallSubject is the subject a call of op goes out on over nc: the plain one without an identity, the
// identified one with it. It fails when this process knows the manifest does not allow the call; the
// server would drop it without a word and leave the caller to its timeout.
func CallSubject(nc *nats.Conn, app, target, op string) (string, error) {
	caller := Of(nc)
	if caller == "" {
		return wire.Call(app, target), nil
	}
	if err := allowed(caller, app, target, op); err != nil {
		return "", err
	}
	return wire.CallFrom(app, target, caller, op), nil
}

// CastSubject is CallSubject for a cast.
func CastSubject(nc *nats.Conn, app, target, op string) (string, error) {
	caller := Of(nc)
	if caller == "" {
		return wire.Cast(app, target), nil
	}
	if err := allowed(caller, app, target, op); err != nil {
		return "", err
	}
	return wire.CastFrom(app, target, caller, op), nil
}

// allowed checks a send against the rules this process was started with. An identity it was not
// started with (the operator CLI) has none to check.
func allowed(caller, app, target, op string) error {
	id := ownOf(caller)
	if id == nil {
		return nil
	}
	if app != id.app {
		return fmt.Errorf("%s/%s: app %q is another one: %w", target, op, app, ErrNotAllowed)
	}
	if Covered(id.calls, Rule{Target: target, Op: op}) {
		return nil
	}
	return fmt.Errorf("%s/%s: %w", target, op, ErrNotAllowed)
}

// MaySpawn checks that this process may start and stop children over nc.
func MaySpawn(nc *nats.Conn) error {
	if id := ownOf(Of(nc)); id != nil && !id.rights.Spawn {
		return fmt.Errorf("starting and stopping children needs the spawn grant: %w", ErrNotAllowed)
	}
	return nil
}

// MayReplay checks that this process may read its event log back over nc.
func MayReplay(nc *nats.Conn) error {
	if id := ownOf(Of(nc)); id != nil && !id.rights.Replay {
		return fmt.Errorf("replaying the event log needs event_log_use = \"rebuild\": %w", ErrNotAllowed)
	}
	return nil
}

// ownOf returns the identity this process was started with if caller is it, nil otherwise.
func ownOf(caller string) *ownIdentity {
	if id := own.Load(); id != nil && id.name == caller {
		return id
	}
	return nil
}
