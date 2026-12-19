package ether

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"

	"github.com/hamicek/aether/internal/identity"
	"github.com/hamicek/aether/internal/lordlease"
	"github.com/hamicek/aether/internal/registry"
	"github.com/hamicek/aether/internal/singleton"
	"github.com/hamicek/aether/internal/wire"
)

func startWithIdentities(t *testing.T) *Ether {
	t.Helper()
	eth, err := Start(context.Background(), Config{Mode: "embedded"}, WithApp("app"), WithIdentities())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(eth.Stop)
	return eth
}

func rules(t *testing.T, list ...string) []identity.Rule {
	t.Helper()
	r, err := identity.ParseRules(list)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func issue(t *testing.T, eth *Ether, r Rights) Keys {
	t.Helper()
	keys, err := eth.Identities().Issue(r)
	if err != nil {
		t.Fatal(err)
	}
	return keys
}

func connectAs(t *testing.T, eth *Ether, caller, seed string) *nats.Conn {
	t.Helper()
	opts, err := identity.Options(caller, []byte(seed))
	if err != nil {
		t.Fatal(err)
	}
	nc, err := nats.Connect(eth.URL(), opts...)
	if err != nil {
		t.Fatalf("connect as %s: %v", caller, err)
	}
	t.Cleanup(nc.Close)
	return nc
}

// A public key is no secret, so knowing one must not be enough to connect with it.
func TestIdentityNeedsItsKey(t *testing.T) {
	eth := startWithIdentities(t)
	keys := issue(t, eth, Rights{App: "app", Name: "a"})
	seed := keys.Bus
	owner, err := nkeys.FromSeed([]byte(seed))
	if err != nil {
		t.Fatal(err)
	}
	pub, err := owner.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	stranger, err := nkeys.CreateUser()
	if err != nil {
		t.Fatal(err)
	}
	strangerPub, err := stranger.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	for what, opts := range map[string][]nats.Option{
		"no key":                        nil,
		"a key nobody issued":           {nats.Nkey(strangerPub, stranger.Sign)},
		"another's public key":          {nats.Nkey(pub, stranger.Sign)},
		"another's key and no real sig": {nats.Nkey(pub, func([]byte) ([]byte, error) { return []byte("x"), nil })},
		"a user name":                   {nats.UserInfo("a", "")},
	} {
		if nc, err := nats.Connect(eth.URL(), opts...); err == nil {
			nc.Close()
			t.Errorf("a client with %s got on the bus", what)
		}
	}
	connectAs(t, eth, "a", seed)

	eth.Identities().Withdraw(keys)
	opts, err := identity.Options("a", []byte(seed))
	if err != nil {
		t.Fatal(err)
	}
	if nc, err := nats.Connect(eth.URL(), opts...); err == nil {
		nc.Close()
		t.Error("a withdrawn identity got on the bus")
	}
}

// Each right opens its own subjects on its own connection and no others.
func TestRightsAreAnAllowList(t *testing.T) {
	eth := startWithIdentities(t)
	const me = "me"
	api := wire.StateAPI
	probes := map[string]string{
		"call a":          wire.CallFrom("app", "a", me, "x"),
		"call a:one":      wire.CallFrom("app", "a", me, "one"),
		"call b":          wire.CallFrom("app", "b", me, "x"),
		"cast a":          wire.CastFrom("app", "a", me, "x"),
		"call as another": wire.CallFrom("app", "a", "b", "one"),
		"call as before":  wire.Call("app", "a"),
		"own log":         wire.EventLog("app", me),
		"another's log":   wire.EventLog("app", "a"),
		"own heartbeat":   wire.Heartbeat(me),
		"event":           wire.Events,
		"the lease":       api + "DIRECT.GET.KV_aether_lords.$KV.aether_lords.app",
		"replay":          api + "DIRECT.GET." + wire.EventLogStream("app", me),
		"another replay":  api + "DIRECT.GET." + wire.EventLogStream("app", "a"),
		"mailbox":         api + "CONSUMER.MSG.NEXT." + wire.Stream("app", me) + "." + me,
		"another mailbox": api + "CONSUMER.MSG.NEXT." + wire.Stream("app", "a") + ".a",
		"a consumer":      api + "CONSUMER.CREATE." + wire.EventLogStream("app", me),
		"ack":             "$JS.ACK." + wire.Stream("app", me) + "." + me + ".1.1.1.1.0",
		"another ack":     "$JS.ACK." + wire.Stream("app", "a") + ".a.1.1.1.1.0",
		"delivery count":  api + "$KV.aether_deliveries.app.me.1",
		"another count":   api + "$KV.aether_deliveries.app.a.1",
		"write a lease":   "$KV.aether_lords.app",
		"and by the API":  api + "$KV.aether_lords.app",
		"JetStream":       "$JS.API.STREAM.CREATE.own",
		"kv":              "$KV.own.k",
		"spawn":           wire.LordCtlFrom(me),
		"spawn as a":      wire.LordCtlFrom("a"),
	}
	always := []string{"own heartbeat", "the lease"}
	for name, c := range map[string]struct {
		rights           Rights
		bus, storage, kv []string // what opens on each connection; nil = there is none
	}{
		"nothing":       {Rights{}, nil, nil, nil},
		"a target":      {Rights{Calls: rules(t, "a")}, []string{"call a", "call a:one", "cast a"}, nil, nil},
		"one operation": {Rights{Calls: rules(t, "a:one")}, []string{"call a:one"}, nil, nil},
		"everyone":      {Rights{Calls: rules(t, "*")}, []string{"call a", "call a:one", "cast a", "call b"}, nil, nil},
		"event log":     {Rights{EventLog: true}, []string{"own log"}, nil, nil},
		"replay":        {Rights{Replay: true}, nil, []string{"replay"}, nil},
		"durable":       {Rights{Durable: true}, nil, []string{"mailbox", "ack", "delivery count"}, nil},
		"kv":            {Rights{KV: true}, nil, nil, []string{"kv", "JetStream", "ack", "another ack", "write a lease"}},
		"spawn":         {Rights{Spawn: true}, []string{"spawn"}, nil, nil},
	} {
		t.Run(name, func(t *testing.T) {
			c.rights.App, c.rights.Name = "app", me
			keys := issue(t, eth, c.rights)
			for _, conn := range []struct {
				name, seed string
				opens      []string
			}{{"bus", keys.Bus, append(c.bus, always...)}, {"storage", keys.Storage, c.storage}, {"kv", keys.KV, c.kv}} {
				if conn.seed == "" {
					if conn.opens != nil {
						t.Errorf("no key for %s", conn.name)
					}
					continue
				}
				nc := connectAs(t, eth, me, conn.seed)
				for what, subject := range probes {
					before := nc.LastError()
					if err := nc.Publish(subject, nil); err != nil {
						t.Fatal(err)
					}
					if err := nc.Flush(); err != nil {
						t.Fatal(err)
					}
					if passed := nc.LastError() == before; passed != slices.Contains(conn.opens, what) {
						t.Errorf("%s on %s (%s): passed = %v", what, conn.name, subject, passed)
					}
				}
			}
		})
	}
}

// The operator may store a message of its choice in a durable mailbox, so it must not be able to have
// one read back to a subject it is denied.
func TestOperatorCannotReadMailboxes(t *testing.T) {
	eth := startWithIdentities(t)
	seed, err := eth.Identities().IssueOperator("app")
	if err != nil {
		t.Fatal(err)
	}
	nc := connectAs(t, eth, wire.OperatorCaller, seed)
	stream := wire.Stream("app", "a")
	for _, subject := range []string{
		wire.StateAPI + "DIRECT.GET." + stream, wire.StateAPI + "STREAM.MSG.GET." + stream, wire.StateAPI + "CONSUMER.CREATE." + stream,
		wire.CallFrom("app", "a", "b", "x"), wire.LordCtl(), wire.LordCtlFrom(wire.OperatorCaller), wire.Ctl("a"),
	} {
		before := nc.LastError()
		if err := nc.Publish(subject, nil); err != nil {
			t.Fatal(err)
		}
		if err := nc.FlushTimeout(2 * time.Second); err != nil {
			t.Fatal(err)
		}
		if nc.LastError() == before {
			t.Errorf("the operator may publish to %s", subject)
		}
	}
}

// Withdrawing an identity closes what it has open, and nobody else's connection.
func TestWithdrawClosesConnections(t *testing.T) {
	eth := startWithIdentities(t)
	keys := issue(t, eth, Rights{App: "app", Name: "kid", Durable: true, KV: true})
	withdrawn := []*nats.Conn{connectAs(t, eth, "kid", keys.Bus), connectAs(t, eth, "kid", keys.Bus),
		connectAs(t, eth, "kid", keys.Storage), connectAs(t, eth, "kid", keys.KV)}
	namesake := connectAs(t, eth, "kid", issue(t, eth, Rights{App: "app", Name: "kid"}).Bus)
	eth.Identities().Withdraw(keys)
	for i, nc := range withdrawn {
		for deadline := time.Now().Add(5 * time.Second); nc.IsConnected(); time.Sleep(5 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("connection %d outlived its identity", i)
			}
		}
	}
	// A client cut off by mistake comes back on its own, so it is the reconnects that tell.
	for who, nc := range map[string]*nats.Conn{"a later identity of the same name": namesake, "the lord": eth.Conn()} {
		if err := nc.FlushTimeout(5 * time.Second); err != nil || nc.Stats().Reconnects != 0 {
			t.Errorf("%s was cut off too: %v, %d reconnects", who, err, nc.Stats().Reconnects)
		}
	}
}

func TestIdentitiesNeedThePlainEmbeddedBus(t *testing.T) {
	for what, cfg := range map[string]Config{
		"external": {Mode: "external", URL: "nats://127.0.0.1:1"},
		"leaf":     {Leaf: &Leaf{Remote: "nats://127.0.0.1:1", Site: "A", Domain: "a"}},
		"security": {Security: &Security{Listen: "127.0.0.1:0"}},
	} {
		if eth, err := Start(context.Background(), cfg, WithApp("app"), WithIdentities()); err == nil {
			eth.Stop()
			t.Errorf("%s: the bus started with identities", what)
		} else if !strings.Contains(err.Error(), "identities need") {
			t.Errorf("%s: %v", what, err)
		}
	}
}

// Without identities the server is configured as it always was.
func TestNoIdentitiesByDefault(t *testing.T) {
	eth, err := Start(context.Background(), Config{Mode: "embedded"}, WithApp("app"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(eth.Stop)
	if eth.Identities() != nil {
		t.Error("the bus has an identity issuer nobody asked for")
	}
	nc, err := nats.Connect(eth.URL())
	if err != nil {
		t.Fatalf("a client without credentials: %v", err)
	}
	nc.Close()
}

// A thrall with the kv grant has a JetStream of its own and nothing of the runtime's, not even when its
// bucket or stream has the same name.
func TestKVGrantLeavesRuntimeStateAlone(t *testing.T) {
	eth := startWithIdentities(t)
	lord, err := eth.State().JetStream()
	if err != nil {
		t.Fatal(err)
	}
	mine, err := connectAs(t, eth, "me", issue(t, eth, Rights{App: "app", Name: "me", KV: true}).KV).JetStream()
	if err != nil {
		t.Fatal(err)
	}
	for _, bucket := range []string{lordlease.Bucket, singleton.Bucket, registry.Bucket, wire.DeliveryBucket} {
		kv, err := lord.CreateKeyValue(&nats.KeyValueConfig{Bucket: bucket})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := kv.Put("k", []byte("v")); err != nil {
			t.Fatal(err)
		}
		if _, err := mine.KeyValue(bucket); !errors.Is(err, nats.ErrBucketNotFound) {
			t.Errorf("%s is there for the thrall: %v", bucket, err)
		}
		own, err := mine.CreateKeyValue(&nats.KeyValueConfig{Bucket: bucket})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := own.Put("k", []byte("forged")); err != nil {
			t.Fatal(err)
		}
		if err := mine.DeleteKeyValue(bucket); err != nil {
			t.Fatal(err)
		}
		if e, err := kv.Get("k"); err != nil || string(e.Value()) != "v" || e.Revision() != 1 {
			t.Errorf("%s changed: %v %v", bucket, e, err)
		}
	}
}

// What the grant is for works: buckets and streams of the thrall's own.
func TestKVGrantGivesJetStreamOfItsOwn(t *testing.T) {
	eth := startWithIdentities(t)
	nc := connectAs(t, eth, "me", issue(t, eth, Rights{App: "app", Name: "me", KV: true}).KV)
	js, err := nc.JetStream(nats.MaxWait(2 * time.Second))
	if err != nil {
		t.Fatal(err)
	}
	must := func(what string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	kv, err := js.CreateKeyValue(&nats.KeyValueConfig{Bucket: "own", History: 5, TTL: time.Minute})
	must("create a bucket", err)
	for _, v := range []string{"1", "2"} {
		_, err = kv.Put("k", []byte(v))
		must("put", err)
	}
	entry, err := kv.Get("k")
	must("get", err)
	if string(entry.Value()) != "2" {
		t.Errorf("get = %q", entry.Value())
	}
	history, err := kv.History("k")
	must("history", err)
	if len(history) != 2 {
		t.Errorf("%d entries of history, want 2", len(history))
	}
	watch, err := kv.Watch(">")
	must("watch", err)
	defer func() { _ = watch.Stop() }()
	select {
	case e := <-watch.Updates():
		if e == nil || e.Key() != "k" {
			t.Errorf("watched %v", e)
		}
	case <-time.After(5 * time.Second):
		t.Error("the watch delivered nothing")
	}

	_, err = js.AddStream(&nats.StreamConfig{Name: "OWN", Subjects: []string{"$KV.own-log.>"}})
	must("create a stream", err)
	_, err = js.UpdateStream(&nats.StreamConfig{Name: "OWN", Subjects: []string{"$KV.own-log.>"}, MaxAge: time.Hour})
	must("update it", err)
	must("purge it", js.PurgeStream("OWN"))
	must("delete it", js.DeleteStream("OWN"))
	must("delete the bucket", js.DeleteKeyValue("own"))
}
