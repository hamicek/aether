package ether

import (
	natsserver "github.com/nats-io/nats-server/v2/server"

	"github.com/hamicek/aether/internal/lordlease"
	"github.com/hamicek/aether/internal/registry"
	"github.com/hamicek/aether/internal/singleton"
	"github.com/hamicek/aether/internal/wire"
)

// rolePermissions returns the NATS subject permissions for a least-privilege role, or nil for the
// lord (which legitimately needs full rights).
//
// The model is deliberately deny-based: allow everything, then subtract the few subjects a role must
// never use. An allow-list would have to enumerate every $JS.> and $KV.> subject the durable
// mailbox, registry and fencing depend on, and would silently break them the moment one was missed;
// the dangerous set is small and specific (driving supervision, forging fencing, and for the
// operator destroying JetStream streams), so denying it is both robust and to the point.
//
// Boundary this enforces: lord vs thrall vs operator. It does NOT isolate one thrall from another -
// a single shared thrall identity cannot be scoped per thrall name, so name-scoped channels
// (aether._lord.<name>.hb/ctl) stay open across thralls. Per-thrall isolation would need per-thrall
// identities, a separate future step.
func rolePermissions(role Role) *natsserver.Permissions {
	// KV write subjects for buckets a client must not forge. KV reads (direct get) go through
	// $JS.API and stay allowed; only the write path publishes to $KV.<bucket>.>.
	fencingKVWrites := []string{
		"$KV." + lordlease.Bucket + ".>",
		"$KV." + singleton.Bucket + ".>",
	}
	// The per-thrall supervision channels (4 tokens: aether._lord.<name>.ctl / .hb). The 3-token
	// LordCtl (wire.LordCtl, aether._lord.ctl) is the thrall->lord inbound channel, handled separately.
	const perThrallCtl = "aether._lord.*.ctl"
	const perThrallHb = "aether._lord.*.hb"
	// The JetStream API calls that destroy or rewrite a stream: delete it, purge it, reconfigure it,
	// or delete one of its messages. Every piece of runtime state lives in a stream: the KV buckets
	// (KV_aether_registry, KV_aether_lords, KV_aether_singletons, KV_aether_deliveries), the durable
	// mailboxes (aether_<app>_<name>) and the event logs (aether_<app>_<name>_evt). The stream name is
	// a single token of the API subject and wildcards match whole tokens only, so the names cannot be
	// matched by prefix, and the mailboxes and logs of dynamic children appear only after the
	// server's permissions are rendered: hence the wildcard over every stream. Create, info, list
	// and direct get stay open. The thrall keeps these rights: a shared thrall identity cannot be
	// scoped to its own streams, so protecting one thrall's state from another needs per-thrall
	// identities.
	streamAdmin := []string{
		"$JS.API.STREAM.DELETE.*",
		"$JS.API.STREAM.PURGE.*",
		"$JS.API.STREAM.UPDATE.*",
		"$JS.API.STREAM.MSG.DELETE.*",
	}

	switch role {
	case RoleThrall:
		// A thrall runs its data plane, beats its own heartbeat and may drive dynamic children via
		// LordCtl, but must not command sibling thralls, forge lifecycle events, or write the fencing
		// leases it only reads. It does write the delivery ledger (wire.DeliveryBucket), where a
		// durable thrall counts the handler starts of a redelivered cast, so that stays allowed.
		deny := append([]string{perThrallCtl, wire.Events}, fencingKVWrites...)
		return &natsserver.Permissions{
			Publish:   &natsserver.SubjectPermission{Allow: []string{">"}, Deny: deny},
			Subscribe: &natsserver.SubjectPermission{Allow: []string{">"}},
		}
	case RoleOperator:
		// An operator calls/casts and observes, but must not drive supervision (LordCtl, per-thrall
		// ctl), pose as a thrall (heartbeats), forge events, write any runtime KV, or destroy any
		// stream. The KV ban includes the delivery ledger, which a thrall writes and must keep
		// writing: a forged attempt count there would have a durable thrall give a healthy cast up as
		// poison. The stream ban closes the path around the KV write ban (deleting or purging the
		// bucket's stream) and protects the mailboxes and event logs, which have no KV subjects.
		deny := append([]string{
			wire.LordCtl(), perThrallCtl, perThrallHb, wire.Events,
			"$KV." + registry.Bucket + ".>",
			"$KV." + wire.DeliveryBucket + ".>",
		}, fencingKVWrites...)
		deny = append(deny, streamAdmin...)
		return &natsserver.Permissions{
			Publish:   &natsserver.SubjectPermission{Allow: []string{">"}, Deny: deny},
			Subscribe: &natsserver.SubjectPermission{Allow: []string{">"}},
		}
	default: // RoleLord: full rights.
		return nil
	}
}
