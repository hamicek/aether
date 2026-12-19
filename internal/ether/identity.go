package ether

import (
	"encoding/base64"
	"fmt"
	"log/slog"
	"math"
	"slices"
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
// The server checks the subject a message is published to, not the one its answer is to go to. What
// keeps the answers away from the state and from the calls of others are the accounts, see there.
type Rights struct {
	App  string
	Name string
	// Calls are the thralls it may call and cast to.
	Calls []identity.Rule
	// EventLog lets it append to its own event log.
	EventLog bool
	Replay   bool // read its own event log back
	Durable  bool // fetch from its own durable mailbox
	KV       bool // use the JetStream of the app, which it shares with the others who may
	Spawn    bool // start and stop children, that is, run any command
}

// Trusted names the rights that let a thrall get around the identities of others; none = it cannot.
// One that runs any command gets to the keys of others outside the bus.
func (r Rights) Trusted() []string {
	if r.Spawn {
		return []string{"spawn"}
	}
	return nil
}

// Keys are the nkey seeds of one thrall, one for each account it connects to. A seed is empty where the
// thrall has no business.
type Keys struct {
	Bus     string
	Storage string
	KV      string
}

// All returns the seeds that were issued.
func (k Keys) All() []string {
	return slices.DeleteFunc([]string{k.Bus, k.Storage, k.KV}, func(seed string) bool { return seed == "" })
}

// readBucket are the requests a KV client reads one bucket of the runtime's state with.
func readBucket(bucket, keys string) []string {
	return []string{
		wire.StateAPI + "STREAM.INFO.KV_" + bucket,
		wire.StateAPI + "DIRECT.GET.KV_" + bucket + ".$KV." + bucket + "." + keys,
	}
}

// onBus are the permissions of the connection a thrall talks to the others on.
func (r Rights) onBus() *natsserver.Permissions {
	pub := []string{
		wire.IdentityInboxAny(), // replies to whoever called
		wire.Heartbeat(r.Name),
	}
	// Fencing.
	pub = append(pub, readBucket(lordlease.Bucket, ">")...)
	pub = append(pub, readBucket(singleton.Bucket, ">")...)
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
		pub = append(pub, wire.StateAPI+"STREAM.INFO."+stream)
	}
	if r.EventLog {
		pub = append(pub, wire.EventLog(r.App, r.Name))
	}
	if r.Spawn {
		pub = append(pub, wire.LordCtlFrom(r.Name))
	}
	return &natsserver.Permissions{
		Publish: &natsserver.SubjectPermission{Allow: pub},
		Subscribe: &natsserver.SubjectPermission{Allow: []string{
			wire.DataFromAnyone(r.App, r.Name),
			wire.Info(r.App, r.Name),
			wire.Ctl(r.Name),
			wire.IdentityInbox(r.Name) + ".>",
		}},
	}
}

// onStorage are the permissions of the connection a thrall reads its streams on, nil if it reads none.
// It creates no consumer: one can be told to deliver anywhere in the account of its stream, which is
// the state. The lord creates that of the mailbox, and a log is read without one.
func (r Rights) onStorage() *natsserver.Permissions {
	var pub []string
	if r.Replay {
		log := wire.EventLogStream(r.App, r.Name)
		pub = append(pub, wire.StateAPI+"STREAM.INFO."+log, wire.StateAPI+"DIRECT.GET."+log)
	}
	if r.Durable {
		stream, counts := wire.Stream(r.App, r.Name), r.App+"."+r.Name+".*"
		pub = append(pub,
			wire.StateAPI+"CONSUMER.INFO."+stream+"."+r.Name,
			wire.StateAPI+"CONSUMER.MSG.NEXT."+stream+"."+r.Name,
			"$JS.ACK."+stream+".>",
			wire.StateAPI+"$KV."+wire.DeliveryBucket+"."+counts,
			"$KV."+wire.DeliveryBucket+"."+counts)
		pub = append(pub, readBucket(wire.DeliveryBucket, counts)...)
	}
	if pub == nil {
		return nil
	}
	return r.ownInboxAnd(pub)
}

// onKV are the permissions of the connection to the JetStream of the app, nil without the grant.
func (r Rights) onKV() *natsserver.Permissions {
	if !r.KV {
		return nil
	}
	return r.ownInboxAnd([]string{"$JS.API.>", "$JS.ACK.>", "$KV.>"})
}

// ownInboxAnd are the permissions to publish to pub and to hear nothing but the answers.
func (r Rights) ownInboxAnd(pub []string) *natsserver.Permissions {
	return &natsserver.Permissions{
		Publish:   &natsserver.SubjectPermission{Allow: pub},
		Subscribe: &natsserver.SubjectPermission{Allow: []string{wire.IdentityInbox(r.Name) + ".>"}},
	}
}

// operatorPermissions are those of the operator CLI: it calls and casts to every thrall under its own
// name and reads the runtime's state. JetStream is open to it for the registry only. It may store a
// message of its choice in a durable mailbox (a cast), so a right to read that mailbox back would let
// it send the message on under a thrall's name.
func operatorPermissions(app string) *natsserver.Permissions {
	return &natsserver.Permissions{
		Publish: &natsserver.SubjectPermission{Allow: []string{
			wire.Call(app, "*") + "." + wire.OperatorCaller + ".*",
			wire.Cast(app, "*") + "." + wire.OperatorCaller + ".*",
			wire.StateAPI + "STREAM.INFO.*",
			wire.StateAPI + "DIRECT.GET.KV_" + registry.Bucket + ".>",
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

	// Set by attach once the server runs. Until then no identity is issued and nobody gets in.
	srv      *natsserver.Server
	accounts *accounts

	mu    sync.RWMutex
	known map[string]issued // by public key
}

type issued struct {
	name        string
	account     *natsserver.Account
	permissions *natsserver.Permissions // nil = unrestricted (the lord)
}

func newIdentities(log *slog.Logger) *Identities {
	return &Identities{log: log, known: map[string]issued{}}
}

// attach divides the running server into accounts and lets i issue identities for them.
func (i *Identities) attach(srv *natsserver.Server, app string) (err error) {
	i.srv = srv
	i.accounts, err = divide(srv, app)
	return err
}

// Issue mints the identity of a thrall and returns its nkey seeds.
func (i *Identities) Issue(r Rights) (Keys, error) {
	var k Keys
	for _, c := range []struct {
		seed        *string
		account     *natsserver.Account
		permissions *natsserver.Permissions
	}{
		{&k.Bus, i.accounts.bus, r.onBus()},
		{&k.Storage, i.accounts.storage, r.onStorage()},
		{&k.KV, i.accounts.kv, r.onKV()},
	} {
		if c.permissions == nil {
			continue
		}
		var err error
		if *c.seed, err = i.issue(r.Name, c.account, c.permissions); err != nil {
			return Keys{}, err
		}
	}
	return k, nil
}

// IssueOperator mints the identity of the operator CLI and returns its nkey seed.
func (i *Identities) IssueOperator(app string) (seed string, err error) {
	return i.issue(wire.OperatorCaller, i.accounts.bus, operatorPermissions(app))
}

// OpenMailbox lets the casts to the thrall name through to its durable mailbox, whose stream exists.
func (i *Identities) OpenMailbox(name string) error { return i.accounts.openMailbox(name) }

func (i *Identities) issue(name string, acc *natsserver.Account, p *natsserver.Permissions) (string, error) {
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
	i.known[pub] = issued{name: name, account: acc, permissions: p}
	i.mu.Unlock()
	return string(seed), nil
}

// Withdraw ends the identity the keys stand for: it opens no further connection, and those it has open
// are closed. A process can outlive the one the lord stopped - a helper it started, say - and would
// otherwise go on sending under the name.
func (i *Identities) Withdraw(k Keys) {
	for _, seed := range k.All() {
		i.withdraw(seed)
	}
}

func (i *Identities) withdraw(seed string) {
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
	c.RegisterUser(&natsserver.User{Username: id.name, Account: id.account, Permissions: id.permissions})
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

// lordOptions mints an identity of the lord's for an account, unrestricted there, and returns its
// connect options.
func (i *Identities) lordOptions(acc *natsserver.Account) ([]nats.Option, error) {
	seed, err := i.issue("lord", acc, nil)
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

// connectLord divides the running server and opens the lord's two connections: bus to the calls, state
// to the runtime's streams.
func (i *Identities) connectLord(srv *natsserver.Server, app string) (bus, state *nats.Conn, err error) {
	if err := i.attach(srv, app); err != nil {
		return nil, nil, err
	}
	connect := func(acc *natsserver.Account) (*nats.Conn, error) {
		opts, err := i.lordOptions(acc)
		if err != nil {
			return nil, err
		}
		return nats.Connect(srv.ClientURL(), opts...)
	}
	if state, err = connect(i.accounts.state); err != nil {
		return nil, nil, err
	}
	if bus, err = connect(i.accounts.bus); err != nil {
		state.Close()
		return nil, nil, err
	}
	return bus, state, nil
}
