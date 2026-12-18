package thrall

import (
	"encoding/json"
	"log/slog"
	"strings"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/identity"
	"github.com/hamicek/aether/internal/wire"
)

// ErrNotAllowed is returned at once for what the manifest does not allow this thrall: a call or cast
// outside its calls list, StartChild and StopChild without the spawn grant, Rebuild of a log that is
// not declared event_log_use = "rebuild". It exists only with identities on ([identity] in the
// manifest).
var ErrNotAllowed = identity.ErrNotAllowed

// Identity is who sent a message, as the bus enforced it: the sender had no say in it. The zero value
// is an unknown sender, which is every sender while identities are off.
type Identity struct {
	// Name is the sending thrall's name in the manifest, or the name a runtime child was started
	// under. Empty for an unknown sender and for the operator.
	Name string
	// Operator is set for a message from the operator CLI.
	Operator bool
}

// Known reports whether the bus vouches for the sender.
func (i Identity) Known() bool { return i.Operator || i.Name != "" }

// Is reports whether the sender is the thrall name. It is false for an unknown sender and for the
// operator, so a check written with it refuses everyone while identities are off.
func (i Identity) Is(name string) bool { return name != "" && i.Name == name }

// String names the sender for a log or an audit record. No thrall can have the operator's name, so the
// two are never mixed up.
func (i Identity) String() string {
	switch {
	case i.Operator:
		return wire.OperatorCaller
	case i.Name != "":
		return i.Name
	default:
		return "unknown"
	}
}

// Caller is who sent the message being handled. It is unknown on the Ctx from Init, for a timer of
// the thrall's own, and whenever identities are off; never is it a name the sender merely claimed.
//
// The limits are in the manifest: a thrall with a right that makes it a trusted one (durable, a
// rebuilt event log, the grants kv and spawn) could still send under a foreign name.
func (c *Ctx) Caller() Identity { return c.caller }

// sentBy sets the caller on a Ctx fresh from forMessage.
func (c *Ctx) sentBy(i Identity) *Ctx {
	c.caller = i
	return c
}

// scope makes an idempotency key the caller's own: two callers that use the same key are two
// operations, and the cached reply to one must not reach the other.
func (i Identity) scope(key string) string {
	if key == "" || !i.Known() {
		return key
	}
	return i.String() + "/" + key // no name contains a slash
}

func identityOf(caller string) Identity {
	if caller == wire.OperatorCaller {
		return Identity{Operator: true}
	}
	return Identity{Name: caller}
}

// verbOf is the verb of a subject the mailbox receives on: its last token, or with identities on the
// one before the caller and the operation.
func (mb *mailbox) verbOf(subject string) string {
	if mb.identified {
		for range 2 {
			subject = subject[:max(strings.LastIndexByte(subject, '.'), 0)]
		}
	}
	return lastToken(subject)
}

// verb is "call" or "cast" for a message the mailbox admitted.
func (l *letter) verb() string { return l.mb.verbOf(l.msg.Subject) }

// open reads the letter's envelope and who sent it. It reports false for a message no handler may see:
// one that is not an envelope, and with identities on one that does not stand by its subject. The
// subject is what the server checked, so the kind and the operation of the envelope must be the ones it
// names; otherwise a thrall allowed one operation could run another through it, and an answer of the
// server's that someone had delivered here could pass for a message of theirs.
func (l *letter) open() (wire.Envelope, bool) {
	var e wire.Envelope
	if json.Unmarshal(l.data, &e) != nil {
		return e, false
	}
	if !l.mb.identified {
		return e, true
	}
	subject := l.subject
	if l.msg != nil {
		subject = l.msg.Subject
	}
	from, ok := wire.ParseFrom(subject)
	if !ok || e.Kind != from.Verb || !from.Is(e.Op) {
		l.mb.logForeign(subject, "it is not what its subject says")
		return e, false
	}
	l.caller = identityOf(from.Caller)
	return e, true
}

// mayAnswer reports whether the reply to msg goes to an inbox of whoever sent it. The server checks only
// that this thrall may publish where it answers, so without this a caller could have the answer sent on
// as a call of this thrall's, or to somebody who waits for another answer.
func mayAnswer(msg *nats.Msg) bool {
	if msg.Reply == "" {
		return true
	}
	from, ok := wire.ParseFrom(msg.Subject)
	return ok && wire.IsInboxOf(from.Caller, msg.Reply)
}

// logForeign records a message an identified thrall drops before any handler sees it.
func (mb *mailbox) logForeign(subject, why string) {
	mb.log.Warn("message dropped: "+why, slog.String("subject", subject))
}

// The subjects a thrall receives on, with identities or without.

func dataSubject(nc *nats.Conn, app, name string) string {
	if identity.Of(nc) != "" {
		return wire.DataFromAnyone(app, name)
	}
	return wire.Data(app, name)
}

func callSubject(nc *nats.Conn, app, name string) string {
	if identity.Of(nc) != "" {
		return wire.CallsFromAnyone(app, name)
	}
	return wire.Call(app, name)
}

func castSubject(nc *nats.Conn, app, name string) string {
	if identity.Of(nc) != "" {
		return wire.CastsFromAnyone(app, name)
	}
	return wire.Cast(app, name)
}
