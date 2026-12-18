package wire

import (
	"fmt"
	"strings"
)

// Addressing with identities on ([identity] in the manifest). A call or cast then carries its caller
// and its operation in the subject, so the server's publish permissions decide both, and the receiver
// reads the caller from something the caller could not choose:
//
//	aether.<app>.<target>.call.<caller>.<op>
//	aether.<app>.<target>.cast.<caller>.<op>
//
// Without identities nothing here is used and the subjects are those of Call and Cast.

const (
	// EnvNkey carries a thrall's own nkey seed, the seed itself and not a path: the lord cannot write
	// a file only the thrall may read when a launcher starts the thrall as a user the lord does not
	// know. A process drops it from its environment once read, so that its own children do not get it.
	EnvNkey = "AETHER_NATS_NKEY"
	// EnvRights carries the thrall's Rights as JSON.
	EnvRights = "AETHER_RIGHTS"
	// OperatorCaller is the caller token of the operator CLI. A thrall's name cannot start with "_"
	// while identities are on, so no thrall can be taken for it.
	OperatorCaller = "_operator"
)

const identityInboxPrefix = "_INBOX.id."

// Rights tells a thrall what it may do, so that its SDK can refuse the rest at once: the server drops a
// message that is not allowed without a word, and the sender would wait for its timeout. It enforces
// nothing, the server does.
type Rights struct {
	Calls  []string `json:"calls"`            // the calls list of the manifest
	Spawn  bool     `json:"spawn,omitempty"`  // may start and stop children
	Replay bool     `json:"replay,omitempty"` // may read its own event log back
}

// CallFrom is the subject caller calls op of the thrall target on.
func CallFrom(app, target, caller, op string) string {
	return Call(app, target) + "." + caller + "." + OpToken(op)
}

// CastFrom is the subject caller casts op to the thrall target on.
func CastFrom(app, target, caller, op string) string {
	return Cast(app, target) + "." + caller + "." + OpToken(op)
}

// CallsFromAnyone, CastsFromAnyone and DataFromAnyone are what a thrall receives on: its calls, its
// casts, and both on the one subscription that keeps them in order (the counterpart of Data).
func CallsFromAnyone(app, name string) string { return Call(app, name) + ".*.*" }
func CastsFromAnyone(app, name string) string { return Cast(app, name) + ".*.*" }
func DataFromAnyone(app, name string) string  { return Data(app, name) + ".*.*" }

// LordCtlFrom is the lord's control channel as one caller addresses it, LordCtlFromAnyone what the
// lord listens on.
func LordCtlFrom(caller string) string { return LordCtl() + "." + caller }
func LordCtlFromAnyone() string        { return LordCtl() + ".*" }

// IdentityInbox is the prefix of the inboxes an identity receives its replies on. Each has its own,
// because a shared one would let every thrall read the replies to all the others.
func IdentityInbox(caller string) string { return identityInboxPrefix + caller }

// IdentityInboxAny is every inbox of every identity: where a reply may be sent.
func IdentityInboxAny() string { return identityInboxPrefix + "*.>" }

// CallerOfInbox returns the identity an inbox prefix belongs to, "" for any other prefix.
func CallerOfInbox(prefix string) string {
	caller, ok := strings.CutPrefix(prefix, identityInboxPrefix)
	if !ok || strings.Contains(caller, ".") {
		return ""
	}
	return caller
}

// IsIdentityInbox reports whether subject is a concrete inbox of some identity.
func IsIdentityInbox(subject string) bool {
	rest, ok := strings.CutPrefix(subject, identityInboxPrefix)
	if !ok {
		return false
	}
	caller, inbox, ok := strings.Cut(rest, ".")
	return ok && caller != "" && inbox != ""
}

// Addressed is what the subject of an identified message says about it.
type Addressed struct {
	Verb   string // "call" or "cast"
	Caller string // who sent it, as the server let it through
	opTok  string
}

// Is reports whether the message's subject names the operation op.
func (a Addressed) Is(op string) bool { return a.opTok == OpToken(op) }

// ParseFrom reads the subject of an identified call or cast. ok is false for any other subject.
func ParseFrom(subject string) (a Addressed, ok bool) {
	var tokens [6]string // on the path of every message, hence no slice
	for i := range tokens {
		var more bool
		tokens[i], subject, more = strings.Cut(subject, ".")
		if more != (i < len(tokens)-1) {
			return Addressed{}, false
		}
	}
	if tokens[0] != "aether" || (tokens[3] != "call" && tokens[3] != "cast") {
		return Addressed{}, false
	}
	return Addressed{Verb: tokens[3], Caller: tokens[4], opTok: tokens[5]}, true
}

// OpToken writes an operation's name as one subject token. Letters, digits, "_" and "-" stay as they
// are; every other byte becomes "=" and two hex digits, so distinct names stay distinct and none can
// add a token or a wildcard. The empty name is a lone "=".
func OpToken(op string) string {
	if op == "" {
		return "="
	}
	if IsToken(op) {
		return op
	}
	var b strings.Builder
	for i := 0; i < len(op); i++ {
		if c := op[i]; isTokenByte(c) {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "=%02X", c)
		}
	}
	return b.String()
}

// IsToken reports whether s can stand in a subject as one token exactly as written.
func IsToken(s string) bool {
	for i := 0; i < len(s); i++ {
		if !isTokenByte(s[i]) {
			return false
		}
	}
	return s != ""
}

func isTokenByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-'
}
