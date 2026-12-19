package ether

import (
	"fmt"
	"sync"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"

	"github.com/hamicek/aether/internal/lordlease"
	"github.com/hamicek/aether/internal/registry"
	"github.com/hamicek/aether/internal/singleton"
	"github.com/hamicek/aether/internal/wire"
)

// accounts are the parts a bus with identities is divided into. A message stays in the account it was
// published in, unless it goes to a subject the account imports from another.
//
// JetStream publishes the answer to a request wherever the request asks for it, without a look at what
// the requester may do. What an account boundary adds is where that is: the answer comes out in the
// account of the requester, and an import does not pass it on. So an answer cannot get into the state,
// and one whose content the requester chose, which takes the right to read a stream, cannot get among
// the calls.
type accounts struct {
	app string

	// state holds everything the runtime lives by. Only the lord connects to it. It is the server's
	// global account, so the streams of a run without identities are found in place.
	state *natsserver.Account
	// bus carries the calls, the casts and the runtime's messages. It has no JetStream.
	bus *natsserver.Account
	// storage is where a thrall reads its mailbox and its event log from. Nobody listens there but for
	// answers to requests of their own.
	storage *natsserver.Account
	// kv has a JetStream of its own, for the thralls granted kv.
	kv *natsserver.Account

	mu        sync.Mutex
	mailboxes map[string]bool // the thralls whose casts are let through to the state
}

// answerLimit is how long the server remembers where an answer goes that has not come or not ended. The end
// of a longer one can go unnoticed, so every replay leaves some of them behind. Nothing here takes as long:
// the longest is a fetch from a mailbox, 5 s in TypeScript, and each part of an answer starts the time anew.
const answerLimit = 15 * time.Second

// divide sets up the accounts of a server that is already running: JetStream can be enabled for an
// account only then.
func divide(srv *natsserver.Server, app string) (*accounts, error) {
	a := &accounts{app: app, state: srv.GlobalAccount(), mailboxes: map[string]bool{}}
	for name, acc := range map[string]**natsserver.Account{
		"AETHER_BUS": &a.bus, "AETHER_STORAGE": &a.storage, "AETHER_KV": &a.kv,
	} {
		var err error
		if *acc, err = srv.RegisterAccount(name); err != nil {
			return nil, fmt.Errorf("NATS account %s: %w", name, err)
		}
	}
	if err := a.kv.EnableJetStream(nil, nil); err != nil {
		return nil, fmt.Errorf("JetStream of the app: %w", err)
	}

	ledger := "$KV." + wire.DeliveryBucket + "." + app + ".*.*"
	for _, p := range []passage{
		{to: a.bus, api: "STREAM.INFO.*"},
		{to: a.bus, api: bucketRead(lordlease.Bucket)},
		{to: a.bus, api: bucketRead(singleton.Bucket)},
		{to: a.bus, api: bucketRead(registry.Bucket)},
		{to: a.bus, subject: wire.EventLog(app, "*")},

		{to: a.storage, api: "STREAM.INFO.*"},
		{to: a.storage, api: "DIRECT.GET.*", answers: natsserver.Streamed}, // replay of a log
		{to: a.storage, api: "CONSUMER.INFO.*.*"},
		// One message a request: an empty one ends a longer answer, and a stored cast may be empty.
		{to: a.storage, api: "CONSUMER.MSG.NEXT.*.*"},
		{to: a.storage, subject: "$JS.ACK.>"},
		{to: a.storage, api: bucketRead(wire.DeliveryBucket)},
		// A KV client with the prefix of the state writes under it, except for nats-py before 2.17.
		{to: a.storage, subject: ledger, as: wire.StateAPI + ledger},
		{to: a.storage, subject: ledger},
	} {
		if err := a.open(p); err != nil {
			return nil, err
		}
	}
	return a, nil
}

func bucketRead(bucket string) string { return "DIRECT.GET.KV_" + bucket + ".>" }

// passage lets requests from an account through to the state, and their answers back.
type passage struct {
	to *natsserver.Account // who may use it

	api     string // a request of the JetStream API, reached under wire.StateAPI; or
	subject string // any other subject of the state
	as      string // what it is called in the account; empty = the same

	answers natsserver.ServiceRespType // a single one unless said otherwise
}

func (a *accounts) open(p passage) error {
	inside, outside := p.subject, p.as
	if p.api != "" {
		inside, outside = "$JS.API."+p.api, wire.StateAPI+p.api
	}
	if outside == "" {
		outside = inside
	}
	if err := a.state.AddServiceExportWithResponse(inside, p.answers, nil); err != nil {
		return fmt.Errorf("open %s to %s: %w", inside, p.to.Name, err)
	}
	if err := a.state.SetServiceExportResponseThreshold(inside, answerLimit); err != nil {
		return fmt.Errorf("open %s to %s: %w", inside, p.to.Name, err)
	}
	if err := p.to.AddServiceImport(a.state, outside, inside); err != nil {
		return fmt.Errorf("open %s to %s: %w", inside, p.to.Name, err)
	}
	return nil
}

// openMailbox lets the casts to a thrall through to its durable mailbox. Casts to the others stay on the
// bus: the way through an account boundary costs more than plain delivery.
func (a *accounts) openMailbox(name string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.mailboxes[name] {
		return nil
	}
	if err := a.open(passage{to: a.bus, subject: wire.CastsFromAnyone(a.app, name)}); err != nil {
		return err
	}
	a.mailboxes[name] = true
	return nil
}
