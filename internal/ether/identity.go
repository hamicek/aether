package ether

import (
	"encoding/base64"
	"fmt"
	"log/slog"
	"math"
	"sync"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"

	"github.com/hamicek/aether/internal/identity"
	"github.com/hamicek/aether/internal/lordlease"
	"github.com/hamicek/aether/internal/registry"
	"github.com/hamicek/aether/internal/singleton"
	"github.com/hamicek/aether/internal/wire"
)

// Rights is what one identity may do on the bus. Nothing is implied: a right that is not set here is
// refused by the server.
//
// The server checks the subject a message is published to. Of the reply subject it carries it only
// makes sure that it is none of JetStream's own, and JetStream publishes its answers there from a
// client of its own. Even the rights every thrall has (to read the leases) therefore let it have an
// answer stored in the event log of another thrall or in a runtime bucket. Rights keep a thrall from
// using the name of another; they do not protect the runtime's state from it. That takes a NATS
// account of its own for the state.
type Rights struct {
	App  string
	Name string
	// Calls are the thralls it may call and cast to.
	Calls []identity.Rule
	// EventLog lets it append to its own event log.
	EventLog bool

	// The rights below make a thrall a trusted one: each gives it JetStream requests that answer with
	// content it can choose, and the server publishes an answer wherever the request asked for it,
	// without a look at the requester's permissions. A thrall that has one can have a message of its
	// own making delivered to another thrall under a foreign name.
	Replay  bool // read its own event log back
	Durable bool // fetch from its own durable mailbox
	KV      bool // use JetStream and KV freely, short of the runtime's own state
	Spawn   bool // start and stop children, that is, run any command
}

// Trusted names the rights that let a thrall get around the identities of others; none = it cannot.
func (r Rights) Trusted() []string {
	var why []string
	for _, right := range []struct {
		name string
		has  bool
	}{{"replay", r.Replay}, {"durable", r.Durable}, {"kv", r.KV}, {"spawn", r.Spawn}} {
		if right.has {
			why = append(why, right.name)
		}
	}
	return why
}

// permissions renders the rights as an allow-list for the server.
func (r Rights) permissions() *natsserver.Permissions {
	pub := []string{
		wire.IdentityInboxAny(), // replies to whoever called
		wire.Heartbeat(r.Name),
		// Fencing: the lease buckets, read only.
		"$JS.API.STREAM.INFO.KV_" + lordlease.Bucket,
		"$JS.API.DIRECT.GET.KV_" + lordlease.Bucket + ".>",
		"$JS.API.STREAM.INFO.KV_" + singleton.Bucket,
		"$JS.API.DIRECT.GET.KV_" + singleton.Bucket + ".>",
	}
	var deny []string
	for _, rule := range r.Calls {
		op := "*"
		if rule.Op != "" {
			op = wire.OpToken(rule.Op)
		}
		pub = append(pub,
			wire.Call(r.App, rule.Target)+"."+r.Name+"."+op,
			wire.Cast(r.App, rule.Target)+"."+r.Name+"."+op)
		// A confirmed cast first looks whether the target has a durable mailbox.
		stream := wire.Stream(r.App, rule.Target)
		if rule.Target == identity.Any {
			stream = "*"
		}
		pub = append(pub, "$JS.API.STREAM.INFO."+stream)
	}
	if r.EventLog {
		pub = append(pub, wire.EventLog(r.App, r.Name))
	}
	if r.Replay {
		pub = append(pub, "$JS.API.STREAM.INFO."+wire.EventLogStream(r.App, r.Name))
		pub = append(pub, consumerSubjects(wire.EventLogStream(r.App, r.Name))...)
	}
	if r.Durable {
		ledger := "$KV." + wire.DeliveryBucket + "." + r.App + "." + r.Name + ".>"
		pub = append(pub, consumerSubjects(wire.Stream(r.App, r.Name))...)
		pub = append(pub, ledger,
			"$JS.API.STREAM.INFO.KV_"+wire.DeliveryBucket,
			"$JS.API.DIRECT.GET.KV_"+wire.DeliveryBucket+"."+ledger)
	}
	if r.KV {
		pub = append(pub, "$JS.API.>", "$JS.ACK.>", "$KV.>")
		deny = runtimeState(r.Durable)
	}
	if r.Spawn {
		pub = append(pub, wire.LordCtlFrom(r.Name))
	}
	return &natsserver.Permissions{
		Publish: &natsserver.SubjectPermission{Allow: pub, Deny: deny},
		Subscribe: &natsserver.SubjectPermission{Allow: []string{
			wire.DataFromAnyone(r.App, r.Name),
			wire.Info(r.App, r.Name),
			wire.Ctl(r.Name),
			wire.IdentityInbox(r.Name) + ".>",
		}},
	}
}

// runtimeState is what a thrall with JetStream at its disposal still must not touch: the buckets that
// hold the lord's lease, the singleton locks, the registry and the delivery ledger. It may neither
// write them nor administer their streams. A durable thrall counts deliveries in the ledger, so it
// keeps writing that one.
//
// The mailboxes and event logs of other thralls are not here: those of runtime children appear only
// after these permissions are handed out, and the trusted thrall this applies to could reach them
// through a stream of its own anyway.
func runtimeState(durable bool) []string {
	buckets := []string{lordlease.Bucket, singleton.Bucket, registry.Bucket, wire.DeliveryBucket}
	// A template creates streams under its own name on publish, past the denies by stream name below.
	// The server embedded now has no templates any more; an older one does.
	deny := []string{"$JS.API.STREAM.TEMPLATE.CREATE.*"}
	for _, b := range buckets {
		if b != wire.DeliveryBucket || !durable {
			deny = append(deny, "$KV."+b+".>")
		}
		for _, op := range []string{"CREATE", "UPDATE", "DELETE", "PURGE", "MSG.DELETE", "RESTORE", "SNAPSHOT"} {
			deny = append(deny, "$JS.API.STREAM."+op+".KV_"+b)
		}
	}
	return deny
}

// consumerSubjects are the requests of a client that reads one stream through a consumer.
func consumerSubjects(stream string) []string {
	return []string{
		"$JS.API.CONSUMER.CREATE." + stream,
		"$JS.API.CONSUMER.CREATE." + stream + ".>",
		"$JS.API.CONSUMER.DURABLE.CREATE." + stream + ".*",
		"$JS.API.CONSUMER.INFO." + stream + ".*",
		"$JS.API.CONSUMER.MSG.NEXT." + stream + ".*",
		"$JS.API.CONSUMER.DELETE." + stream + ".*",
		"$JS.ACK." + stream + ".>",
	}
}

// operatorPermissions are those of the operator CLI: it calls and casts to every thrall under its own
// name and reads the runtime's state. JetStream is open to it for the registry only. It may store a
// message of its choice in a durable mailbox (a cast), so a right to read that mailbox back would let
// it send the message on under a thrall's name. What Rights says about reply subjects holds for it too.
func operatorPermissions(app string) *natsserver.Permissions {
	return &natsserver.Permissions{
		Publish: &natsserver.SubjectPermission{Allow: []string{
			wire.Call(app, "*") + "." + wire.OperatorCaller + ".*",
			wire.Cast(app, "*") + "." + wire.OperatorCaller + ".*",
			"$JS.API.STREAM.INFO.*",
			"$JS.API.DIRECT.GET.KV_" + registry.Bucket + ".>",
		}},
		Subscribe: &natsserver.SubjectPermission{Allow: []string{
			wire.IdentityInbox(wire.OperatorCaller) + ".>",
			wire.Events,
			wire.HeartbeatAll(),
			wire.FleetHealthAll(),
		}},
	}
}

// Identities issues the identities of an embedded bus and admits only connections that hold one. The
// server asks it about every connection, so an identity can be added or withdrawn at any time without
// reloading the server's options.
type Identities struct {
	log *slog.Logger
	srv *natsserver.Server // set once the server exists, before any identity but the lord's is issued

	mu    sync.RWMutex
	known map[string]issued // by public key
}

type issued struct {
	name        string
	permissions *natsserver.Permissions // nil = unrestricted (the lord)
}

func newIdentities(log *slog.Logger) *Identities {
	return &Identities{log: log, known: map[string]issued{}}
}

// Issue mints the identity of a thrall and returns its nkey seed.
func (i *Identities) Issue(r Rights) (seed string, err error) {
	return i.issue(r.Name, r.permissions())
}

// IssueOperator mints the identity of the operator CLI and returns its nkey seed.
func (i *Identities) IssueOperator(app string) (seed string, err error) {
	return i.issue(wire.OperatorCaller, operatorPermissions(app))
}

func (i *Identities) issue(name string, p *natsserver.Permissions) (string, error) {
	kp, err := nkeys.CreateUser()
	if err != nil {
		return "", fmt.Errorf("identity of %s: %w", name, err)
	}
	pub, err := kp.PublicKey()
	if err != nil {
		return "", fmt.Errorf("identity of %s: %w", name, err)
	}
	seed, err := kp.Seed()
	if err != nil {
		return "", fmt.Errorf("identity of %s: %w", name, err)
	}
	i.mu.Lock()
	i.known[pub] = issued{name: name, permissions: p}
	i.mu.Unlock()
	return string(seed), nil
}

// Withdraw ends the identity a seed stands for: it opens no further connection, and those it has open
// are closed. A process can outlive the one the lord stopped - a helper it started, say - and would
// otherwise go on sending under the name.
func (i *Identities) Withdraw(seed string) {
	kp, err := nkeys.FromSeed([]byte(seed))
	if err != nil {
		return // not a seed this issued
	}
	pub, err := kp.PublicKey()
	if err != nil {
		return
	}
	i.mu.Lock()
	delete(i.known, pub)
	i.mu.Unlock()
	if err := i.disconnect(pub); err != nil {
		i.log.Warn("connections of a withdrawn identity were not closed", slog.Any("err", err))
	}
}

// disconnect closes every connection authenticated with the key pub.
func (i *Identities) disconnect(pub string) error {
	if i.srv == nil {
		return nil
	}
	open, err := i.srv.Connz(&natsserver.ConnzOptions{Username: true, Limit: math.MaxInt32})
	if err != nil {
		return err
	}
	for _, c := range open.Conns {
		if c.AuthorizedUser == pub {
			_ = i.srv.DisconnectClientByID(c.Cid) // fails only when it is already gone
		}
	}
	return nil
}

// Check implements the server's custom authentication: it admits a client that signed the server's
// nonce with the key of an issued identity, with the permissions of that identity.
func (i *Identities) Check(c natsserver.ClientAuthentication) bool {
	opts := c.GetOpts()
	i.mu.RLock()
	id, ok := i.known[opts.Nkey]
	i.mu.RUnlock()
	if !ok {
		i.log.Warn("bus connection refused: it presents no identity issued by this lord (an SDK without identities?)",
			slog.String("client", opts.Name), slog.String("lang", opts.Lang))
		return false
	}
	if !signed(opts.Nkey, opts.Sig, c.GetNonce()) {
		i.log.Warn("bus connection refused: wrong signature", slog.String("identity", id.name))
		return false
	}
	c.RegisterUser(&natsserver.User{Username: id.name, Permissions: id.permissions})
	return true
}

// signed verifies a client's signature of the nonce, which clients encode with or without padding.
func signed(pub, signature string, nonce []byte) bool {
	sig, err := base64.RawURLEncoding.DecodeString(signature)
	if err != nil {
		if sig, err = base64.StdEncoding.DecodeString(signature); err != nil {
			return false
		}
	}
	kp, err := nkeys.FromPublicKey(pub)
	return err == nil && kp.Verify(nonce, sig) == nil
}

// secure makes the server options ask i about every client.
func (i *Identities) secure(opts *natsserver.Options) {
	opts.CustomClientAuthentication = i
	opts.AlwaysEnableNonce = true
}

// lordOptions mints the lord's own identity, unrestricted, and returns its connect options.
func (i *Identities) lordOptions() ([]nats.Option, error) {
	seed, err := i.issue("lord", nil)
	if err != nil {
		return nil, err
	}
	kp, err := nkeys.FromSeed([]byte(seed))
	if err != nil {
		return nil, err
	}
	pub, err := kp.PublicKey()
	if err != nil {
		return nil, err
	}
	return []nats.Option{nats.Nkey(pub, kp.Sign)}, nil
}
