package lord

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/ether"
	"github.com/hamicek/aether/internal/identity"
	"github.com/hamicek/aether/internal/wire"
)

// Identity is the [identity] section: with Enabled every thrall runs with an identity of its own and
// may do on the bus only what its manifest entry says. It is a switch for the whole app, because one
// thrall left without limits could send under the name of any other.
type Identity struct {
	Enabled bool `toml:"enabled"`
}

// Grants a manifest entry can name in grants. The other rights follow from the entry's own settings
// (event_log, event_log_use, durable, calls).
const (
	grantKV    = "kv"    // JetStream and KV of the thrall's own
	grantSpawn = "spawn" // ctx.StartChild and StopChild
)

// validateIdentity checks the identity settings of the whole manifest.
func (m *Manifest) validateIdentity() error {
	if !m.Identity.Enabled {
		for _, t := range m.Thralls {
			if t.Calls != nil || t.Grants != nil {
				return fmt.Errorf("thrall %q: calls and grants are enforced only with identities on; set enabled = true in [identity]", t.Name)
			}
		}
		return nil
	}
	if m.Nats.Mode == "external" {
		return errors.New("identity: only the embedded bus can enforce identities, not nats.mode = \"external\"")
	}
	if m.Nats.Leaf != nil || m.Nats.Security != nil {
		return errors.New("identity: not supported together with nats.leaf or nats.security yet")
	}
	if !wire.IsToken(m.App) {
		return fmt.Errorf("identity: app %q must consist of letters, digits, _ and -", m.App)
	}
	declared := map[string]bool{}
	spawns := false
	for _, t := range m.Thralls {
		declared[t.Name] = true
		spawns = spawns || slices.Contains(t.Grants, grantSpawn)
	}
	for _, e := range m.Edge.HTTP {
		if err := validateIdentityName(e.Name); err != nil {
			return fmt.Errorf("edge.http %q: %w", e.Name, err)
		}
	}
	for _, t := range m.Thralls {
		if err := validateIdentityName(t.Name); err != nil {
			return fmt.Errorf("thrall %q: %w", t.Name, err)
		}
		rules, err := validateRights(t.Calls, t.Grants)
		if err != nil {
			return fmt.Errorf("thrall %q: %w", t.Name, err)
		}
		if err := validateLogPurpose(t); err != nil {
			return fmt.Errorf("thrall %q: %w", t.Name, err)
		}
		for _, r := range rules {
			// A name nobody declares is a typo, unless it can be that of a child started at runtime.
			if r.Target != identity.Any && !declared[r.Target] && !spawns {
				return fmt.Errorf("thrall %q: calls: %q is not a declared thrall (%s)", t.Name, r.Target, declaredThrallsHint(m.Thralls))
			}
		}
	}
	return nil
}

func validateIdentityName(name string) error {
	if !wire.IsToken(name) || strings.HasPrefix(name, "_") {
		return errors.New("with identities on a name consists of letters, digits, _ and -, and does not start with _")
	}
	return nil
}

// validateLogPurpose demands that an event log says what it is for: reading it back is a right of its
// own, and without one a Rebuild in init would fail on every start.
func validateLogPurpose(spec ThrallSpec) error {
	if spec.EventLog && spec.EventLogUse == "" {
		return errors.New("with identities on event_log needs event_log_use: \"rebuild\" to read the log back, \"audit\" to only write it")
	}
	return nil
}

func validateRights(calls, grants []string) ([]identity.Rule, error) {
	for _, g := range grants {
		if g != grantKV && g != grantSpawn {
			return nil, fmt.Errorf("grants: unknown grant %q (known: %s, %s)", g, grantKV, grantSpawn)
		}
	}
	return identity.ParseRules(calls)
}

// rightsOf derives a thrall's rights from its spec, whose calls and grants have been validated.
func rightsOf(app string, spec ThrallSpec) (ether.Rights, error) {
	rules, err := validateRights(spec.Calls, spec.Grants)
	if err != nil {
		return ether.Rights{}, err
	}
	return ether.Rights{
		App:      app,
		Name:     spec.Name,
		Calls:    rules,
		EventLog: spec.EventLog,
		Replay:   spec.EventLog && spec.EventLogUse == "rebuild",
		Durable:  spec.Durable,
		KV:       slices.Contains(spec.Grants, grantKV),
		Spawn:    slices.Contains(spec.Grants, grantSpawn),
	}, nil
}

// issueIdentity gives ch an identity of its own when the bus runs with identities. The identity
// lasts as long as the child: a restarted process comes back with the same one.
func (l *Lord) issueIdentity(ch *child) error {
	ids := l.ether.Identities()
	if ids == nil {
		return nil
	}
	rights, err := rightsOf(l.manifest.App, ch.spec)
	if err != nil {
		return err
	}
	if ch.identitySeed, err = ids.Issue(rights); err != nil {
		return err
	}
	told, err := json.Marshal(wire.Rights{
		Calls: append([]string{}, ch.spec.Calls...), Spawn: rights.Spawn, Replay: rights.Replay})
	if err != nil {
		return err
	}
	ch.identityRights = string(told)
	if why := rights.Trusted(); len(why) > 0 {
		l.log.Info("trusted thrall: its rights let it send under the name of another",
			slog.String("name", ch.spec.Name), slog.String("rights", strings.Join(why, ", ")))
	}
	return nil
}

// withdrawIdentity ends the identity of a child that is gone for good.
func (l *Lord) withdrawIdentity(ch *child) {
	if ids := l.ether.Identities(); ids != nil && ch.identitySeed != "" {
		ids.Withdraw(ch.identitySeed)
	}
}

// edgeCallsIf are the rights of a built-in edge server with identities on: the operations its routes
// lead to.
func edgeCallsIf(enabled bool, e EdgeHTTPSpec) []string {
	if !enabled {
		return nil
	}
	var calls []string
	for _, r := range e.Routes {
		calls = append(calls, identity.Rule{Target: r.Thrall, Op: r.Op}.String())
	}
	slices.Sort(calls)
	return slices.Compact(calls)
}

// checkChildRights refuses a runtime child that asks for more than its parent has. The child may
// call its parent too, which the parent cannot have in its own list.
func (l *Lord) checkChildRights(parent string, spec ThrallSpec) error {
	if l.ether.Identities() == nil {
		if spec.Calls != nil || spec.Grants != nil {
			return errors.New("calls and grants are enforced only with identities on")
		}
		return nil
	}
	if err := validateIdentityName(spec.Name); err != nil {
		return err
	}
	if err := validateLogPurpose(spec); err != nil {
		return err
	}
	rules, err := validateRights(spec.Calls, spec.Grants)
	if err != nil {
		return err
	}
	parentSpec, ok := l.specOf(parent)
	if !ok {
		return fmt.Errorf("unknown parent %q", parent)
	}
	has, err := identity.ParseRules(parentSpec.Calls)
	if err != nil {
		return err
	}
	for _, r := range rules {
		if r.Target != parent && !identity.Covered(has, r) {
			return fmt.Errorf("calls: %q is not among the calls of its parent %q", r, parent)
		}
	}
	for _, g := range spec.Grants {
		if !slices.Contains(parentSpec.Grants, g) {
			return fmt.Errorf("grants: %q is not among the grants of its parent %q", g, parent)
		}
	}
	return nil
}

func (l *Lord) specOf(name string) (ThrallSpec, bool) {
	l.childrenMu.RLock()
	defer l.childrenMu.RUnlock()
	for _, c := range l.children {
		if c.spec.Name == name {
			return c.spec, true
		}
	}
	return ThrallSpec{}, false
}

// controlSubject is where the lord takes requests of its thralls.
func (l *Lord) controlSubject() string {
	if l.ether.Identities() != nil {
		return wire.LordCtlFromAnyone()
	}
	return wire.LordCtl()
}

// castSubject is what the durable mailbox of the thrall name captures.
func (l *Lord) castSubject(name string) string {
	return castSubjectIf(l.ether.Identities() != nil, l.manifest.App, name)
}

func castSubjectIf(identities bool, app, name string) string {
	if identities {
		return wire.CastsFromAnyone(app, name)
	}
	return wire.Cast(app, name)
}

// isMailboxOfOtherSetting reports whether a stream is the durable mailbox the lord itself made for the
// thrall name while [identity] was set the other way.
func (l *Lord) isMailboxOfOtherSetting(si *nats.StreamInfo, name string) bool {
	other := castSubjectIf(l.ether.Identities() == nil, l.manifest.App, name)
	return si.Config.Retention == nats.WorkQueuePolicy && slices.Equal(si.Config.Subjects, []string{other})
}

// controlCaller is who sent a request on the lord's control channel, "" when identities are off.
func controlCaller(subject string) string {
	caller, _ := strings.CutPrefix(subject, wire.LordCtl()+".")
	if caller == subject {
		return ""
	}
	return caller
}
