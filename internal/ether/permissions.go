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
// The model is deliberately deny-based: allow everything, then subtract the subjects a role must
// never use. An allow-list would have to enumerate every $JS.> and $KV.> subject the durable
// mailbox, registry and fencing depend on, and would silently break them the moment one was missed.
// The deny lists are not small, though. Keeping the operator away from runtime state takes more than
// the write subjects of that state: JetStream acts on a client's behalf through its own internal
// client, which publish permissions do not reach (a stream republishes, a consumer hands out and
// removes messages), so the API calls that set such an action up are denied as well. Each group below
// says what it closes and why.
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
	// Stream administration: every JetStream API call that creates, destroys or rewrites a stream.
	// Every piece of runtime state lives in a stream: the KV buckets (KV_aether_registry,
	// KV_aether_lords, KV_aether_singletons, KV_aether_deliveries), the durable mailboxes
	// (aether_<app>_<name>) and the event logs (aether_<app>_<name>_evt). The stream name is a
	// single token of the API subject and wildcards match whole tokens only, so the names cannot be
	// matched by prefix, and the mailboxes and logs of dynamic children appear only after the
	// server's permissions are rendered: hence the wildcard over every stream. Info, list and direct
	// get stay open, so the state can still be read. The thrall keeps these rights: it is not given
	// this group, as a shared thrall identity cannot be scoped to its own streams.
	streamAdmin := []string{
		// Creating a stream at all, which also covers a restore from a snapshot and a template that
		// creates streams on publish. A stream's RePublish is carried out by the server's internal
		// client, outside the creator's publish permissions, so a stream of the operator's own could
		// forward its messages into any runtime KV bucket (a rollup header wipes the bucket) or onto
		// LordCtl, around every publish deny below. A stream created ahead of the lord under the name
		// of a future mailbox or event log would also be adopted by the lord as it finds it.
		"$JS.API.STREAM.CREATE.*",
		"$JS.API.STREAM.RESTORE.*",
		"$JS.API.STREAM.TEMPLATE.CREATE.*",
		// Deleting, purging or reconfiguring a stream, or deleting one of its messages: the way
		// around the KV write deny (purging a bucket's stream) and the only way to destroy a mailbox
		// or an event log.
		"$JS.API.STREAM.DELETE.*",
		"$JS.API.STREAM.PURGE.*",
		"$JS.API.STREAM.UPDATE.*",
		"$JS.API.STREAM.MSG.DELETE.*",
	}
	// Consumer draining: taking casts out of a durable thrall's mailbox. A durable thrall reads its
	// WorkQueue mailbox through a durable pull consumer named after it, and a client that binds to
	// that consumer and fetches and acknowledges from it removes the casts before the thrall ever
	// sees them; one that deletes the consumer leaves the thrall fetching from nothing. Denied:
	// fetching from a pull consumer, acknowledging any delivered message (which also covers a nak or
	// a term of the casts a thrall holds), deleting a consumer, and the legacy durable create.
	//
	// Known limit: $JS.API.CONSUMER.CREATE.> stays open. The KV Keys and Watch the operator reads
	// the registry with (aether ps) create a named ordered consumer through
	// $JS.API.CONSUMER.CREATE.<stream>.<name>.<filter> (nats.go v1.37), and a durable consumer is
	// updated through that same subject. An operator can therefore still reconfigure a thrall's
	// consumer (its ack wait or max deliver, for one) or, while a mailbox has no consumer yet,
	// occupy its work queue with one of its own; it cannot take a cast out of the mailbox.
	//
	// Cost: nats.go deletes the ordered consumer behind a KV Keys or Watch when it stops. For the
	// operator that delete is refused, so the stop waits out the JetStream MaxWait before it returns,
	// and the server removes the consumer once it has been inactive for its threshold. aether ps does
	// not pay this: registry.List reads the keys from the subjects the bucket's stream holds.
	consumerDraining := []string{
		"$JS.API.CONSUMER.MSG.NEXT.*.*",
		"$JS.ACK.>",
		"$JS.API.CONSUMER.DELETE.*.*",
		"$JS.API.CONSUMER.DURABLE.CREATE.*.*",
	}
	// Event log writes: an event appended to a thrall's event log is replayed into its state on the
	// next init, and in a log bounded by count or size every append evicts the oldest event. Only the
	// thrall that owns the log appends to it.
	eventLogWrites := wire.EventLog("*", "*")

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
		// An operator calls/casts and observes. It must not drive supervision (LordCtl, per-thrall
		// ctl), pose as a thrall (heartbeats), forge events, write any runtime KV or event log,
		// administer streams, or drain a durable mailbox. The KV ban includes the delivery ledger,
		// which a thrall writes and must keep writing: a forged attempt count there would have a
		// durable thrall give a healthy cast up as poison.
		deny := append([]string{
			wire.LordCtl(), perThrallCtl, perThrallHb, wire.Events,
			"$KV." + registry.Bucket + ".>",
			"$KV." + wire.DeliveryBucket + ".>",
			eventLogWrites,
		}, fencingKVWrites...)
		deny = append(deny, streamAdmin...)
		deny = append(deny, consumerDraining...)
		return &natsserver.Permissions{
			Publish:   &natsserver.SubjectPermission{Allow: []string{">"}, Deny: deny},
			Subscribe: &natsserver.SubjectPermission{Allow: []string{">"}},
		}
	default: // RoleLord: full rights.
		return nil
	}
}
