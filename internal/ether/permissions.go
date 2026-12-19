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
// client, which publish permissions do not reach (a stream republishes, a push consumer and a stream
// snapshot deliver, a consumer hands out and removes messages), so the API calls that set such an
// action up are denied as well. The consumer and snapshot denies close the paths whose destination
// travels in the body of a request, the stream denies the ones a stream's configuration names. Each
// group below says what it closes and why.
//
// Known limit: the reply subject of a request. The server checks the subject a client publishes to
// against its publish permissions. Of the reply subject the message carries it refuses only those
// under $JS., so no stream is deleted or purged that way, and JetStream publishes every answer (an
// API response, a PubAck, the stored message a direct get returns) from its internal client onto
// that reply subject. So an operator, and a thrall, can still have
// server-generated content, or a message it stored in a bucket it may write, published onto a subject
// it is denied: an API response sent into the lord-liveness bucket overwrites the app's lease, and
// every thrall fenced on it exits; a spawn envelope stored in an application's KV and direct-got with
// LordCtl as the reply reaches the lord as a command it runs; a stored rollup direct-got into a
// runtime bucket wipes the bucket; a cast into a durable mailbox whose reply is an event log appends
// the PubAck to that log. Subject permissions cannot express a rule on reply subjects. The boundary
// that holds is a NATS account of its own for the runtime state and the lord's control subjects,
// which is not built yet. Until then the role tier guards against mistakes (a CLI or a thrall that
// reaches for the wrong subject), not against someone deliberately misusing the operator or thrall
// identity.
//
// Boundary this draws, within that limit: lord vs thrall vs operator. It does NOT isolate one thrall
// from another - a single shared thrall identity cannot be scoped per thrall name, so name-scoped
// channels (aether._lord.<name>.hb/ctl) stay open across thralls. Isolating thralls from each other is
// the job of Identities, which do not combine with these roles yet.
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
	// Stream administration: every JetStream API call that creates, destroys or rewrites a stream, and
	// the snapshot, which delivers one.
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
		// creates streams on publish (the embedded server has no templates any more). A stream's RePublish is carried out by the server's internal
		// client, outside the creator's publish permissions, so a stream of the operator's own could
		// forward its messages into any runtime KV bucket (a rollup header wipes the bucket) or onto
		// LordCtl, around every publish deny below. A stream created ahead of the lord under the name
		// of a future mailbox or event log would also keep the lord from starting the thrall.
		"$JS.API.STREAM.CREATE.*",
		"$JS.API.STREAM.RESTORE.*",
		"$JS.API.STREAM.TEMPLATE.CREATE.*",
		// Deleting, purging or reconfiguring a stream, or deleting one of its messages: the way
		// around the KV write deny (purging a bucket's stream) and the way to destroy a mailbox or
		// an event log.
		"$JS.API.STREAM.DELETE.*",
		"$JS.API.STREAM.PURGE.*",
		"$JS.API.STREAM.UPDATE.*",
		"$JS.API.STREAM.MSG.DELETE.*",
		// Snapshotting a stream. The server streams the snapshot's chunks through its internal client
		// to the deliver subject named in the body of the request, as it delivers a push consumer's
		// messages (see consumerAccess), so no publish permission applies to them: an operator could
		// have them delivered onto LordCtl or into a runtime KV bucket. The chunks are the stream's
		// archive, not content the operator chooses, but they land on a subject it is denied. The
		// aether CLI never snapshots; a backup runs with the lord identity.
		"$JS.API.STREAM.SNAPSHOT.*",
	}
	// Consumer access: creating, updating, fetching from, acknowledging on, pausing, resetting or
	// deleting a consumer.
	//
	// A durable thrall reads its WorkQueue mailbox through a durable pull consumer named after it, and
	// a client that binds to that consumer and fetches and acknowledges from it removes the casts
	// before the thrall ever sees them; one that deletes the consumer leaves the thrall fetching from
	// nothing, and one that updates it (a durable is updated through its create subject) can lower its
	// max deliver or ack wait. Pausing the consumer stops the thrall's casts until a time the client
	// chooses, and resetting it to a later sequence skips them, after which the server drops them from
	// the mailbox. A client that creates a consumer of its own can occupy a mailbox's work queue before
	// the thrall's consumer exists.
	//
	// A push consumer is the wider hole: the server delivers its messages through its own internal
	// client, and the deliver subject travels in the body of the create request, so no publish
	// permission applies to it. An operator that may create one can write a message into a bucket it
	// may write (an application's KV) and have it delivered onto LordCtl (a spawn the lord runs),
	// into a runtime KV bucket (a rollup header wipes the bucket) or onto the lifecycle events.
	// Subject permissions reach the request that creates it, not its deliveries, so the create
	// subject is denied. $JS.API.CONSUMER.CREATE.> covers the legacy ephemeral create (<stream>), the
	// named create (<stream>.<name>) and the filtered one (<stream>.<name>.<filter>); the legacy
	// durable create has its own subject. With the snapshot deny in streamAdmin this closes the paths
	// whose destination travels in a request body; a destination given as a request's reply subject
	// stays open (see the known limit above rolePermissions).
	//
	// Known limit: nats.go runs KV Keys and Watch over an ordered consumer it creates through
	// $JS.API.CONSUMER.CREATE, so the operator has neither. The aether CLI needs no consumer
	// (registry.List reads the keys from the subjects the bucket's stream holds, describe reads with a
	// direct get, events and fleet subscribe); an operator tool that needs Keys or Watch runs with the
	// lord identity.
	consumerAccess := []string{
		"$JS.API.CONSUMER.CREATE.>",
		"$JS.API.CONSUMER.DURABLE.CREATE.*.*",
		"$JS.API.CONSUMER.MSG.NEXT.*.*",
		"$JS.ACK.>",
		"$JS.API.CONSUMER.DELETE.*.*",
		"$JS.API.CONSUMER.PAUSE.*.*",
		"$JS.API.CONSUMER.RESET.*.*",
		"$JS.API.CONSUMER.UNPIN.*.*",
	}
	// Cluster administration: moving the replicas and leaders of streams and consumers, and running the
	// cluster itself. A lone embedded server carries none of it out. It is denied so that all the
	// operator has of the JetStream API is reading, whatever a server of a newer version adds:
	// TestOperatorOnlyReadsTheJetStreamAPI goes through the API of the embedded one.
	clusterAdmin := []string{
		"$JS.API.STREAM.PEER.>",
		"$JS.API.STREAM.LEADER.>",
		"$JS.API.STREAM.CANCEL_MOVE.*",
		"$JS.API.CONSUMER.PEER.>",
		"$JS.API.CONSUMER.LEADER.>",
		"$JS.API.META.>",
		"$JS.API.SERVER.>",
		"$JS.API.ACCOUNT.>",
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
		// durable thrall counts the handler starts of a redelivered cast, so that stays allowed. The
		// denies stop the thrall's own publishes, not JetStream answering a request of the thrall's
		// onto one of these subjects (the known limit above rolePermissions).
		deny := append([]string{perThrallCtl, wire.Events}, fencingKVWrites...)
		return &natsserver.Permissions{
			Publish:   &natsserver.SubjectPermission{Allow: []string{">"}, Deny: deny},
			Subscribe: &natsserver.SubjectPermission{Allow: []string{">"}},
		}
	case RoleOperator:
		// An operator calls/casts and observes. It must not drive supervision (LordCtl, per-thrall
		// ctl), pose as a thrall (heartbeats), forge events, write any runtime KV or event log,
		// administer or snapshot streams, or create, use, pause or delete a consumer. The KV ban includes the
		// delivery ledger, which a thrall writes and must keep writing: a forged attempt count there
		// would have a durable thrall give a healthy cast up as poison. As for the thrall, the denies
		// stop the operator's own publishes, not JetStream answering a request of the operator's onto
		// one of these subjects (the known limit above rolePermissions).
		deny := append([]string{
			wire.LordCtl(), perThrallCtl, perThrallHb, wire.Events,
			"$KV." + registry.Bucket + ".>",
			"$KV." + wire.DeliveryBucket + ".>",
			eventLogWrites,
		}, fencingKVWrites...)
		deny = append(deny, streamAdmin...)
		deny = append(deny, consumerAccess...)
		deny = append(deny, clusterAdmin...)
		return &natsserver.Permissions{
			Publish:   &natsserver.SubjectPermission{Allow: []string{">"}, Deny: deny},
			Subscribe: &natsserver.SubjectPermission{Allow: []string{">"}},
		}
	default: // RoleLord: full rights.
		return nil
	}
}
