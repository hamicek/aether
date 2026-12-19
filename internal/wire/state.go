package wire

import (
	"strings"
	"time"
)

// With identities on the runtime's state (leases, locks, the registry, durable mailboxes, event logs)
// lives in a NATS account of its own, and a thrall reaches the parts it may use through imports. The
// server answers the JetStream API of an account only for that account, so the one of the state goes by
// another prefix in the others.
const StateAPI = "$JS.state.API."

const (
	// EnvNkeyStorage and EnvNkeyKV carry the seeds of a thrall's further connections, like EnvNkey does
	// that of its first: one to read its mailbox and its event log on, one to the app's own JetStream.
	EnvNkeyStorage = "AETHER_NATS_NKEY_STORAGE"
	EnvNkeyKV      = "AETHER_NATS_NKEY_KV"
)

// The consumer of a durable mailbox, named after the thrall. It is created by the lord with identities
// on, by the SDK otherwise.
const (
	MailboxAckWait       = 30 * time.Second
	MailboxMaxAckPending = 512
)

// MailboxOwner returns the thrall whose durable mailbox captures subject, when that is one of the app's
// with identities on (see CastsFromAnyone).
func MailboxOwner(app, subject string) (name string, ok bool) {
	rest, ok := strings.CutPrefix(subject, "aether."+app+".")
	if !ok {
		return "", false
	}
	name, ok = strings.CutSuffix(rest, ".cast.*.*")
	return name, ok && IsToken(name)
}
