package ether

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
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

func issue(t *testing.T, eth *Ether, r Rights) string {
	t.Helper()
	seed, err := eth.Identities().Issue(r)
	if err != nil {
		t.Fatal(err)
	}
	return seed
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
	seed := issue(t, eth, Rights{App: "app", Name: "a"})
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

	eth.Identities().Withdraw(seed)
	opts, err := identity.Options("a", []byte(seed))
	if err != nil {
		t.Fatal(err)
	}
	if nc, err := nats.Connect(eth.URL(), opts...); err == nil {
		nc.Close()
		t.Error("a withdrawn identity got on the bus")
	}
}

// Each right opens its own subjects and no others.
func TestRightsAreAnAllowList(t *testing.T) {
	eth := startWithIdentities(t)
	const me = "me"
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
		"replay":          "$JS.API.CONSUMER.CREATE." + wire.EventLogStream("app", me),
		"another replay":  "$JS.API.CONSUMER.CREATE." + wire.EventLogStream("app", "a"),
		"mailbox":         "$JS.API.CONSUMER.MSG.NEXT." + wire.Stream("app", me) + "." + me,
		"another mailbox": "$JS.API.CONSUMER.MSG.NEXT." + wire.Stream("app", "a") + ".a",
		"kv":              "$KV.own.k",
		"lease":           "$KV.aether_lords.app",
		"delivery count":  "$KV.aether_deliveries.app.me.1",
		"another count":   "$KV.aether_deliveries.app.a.1",
		"registry":        "$KV.aether_registry.a",
		"spawn":           wire.LordCtlFrom(me),
		"spawn as a":      wire.LordCtlFrom("a"),
	}
	always := []string{"own heartbeat"}
	for name, c := range map[string]struct {
		rights Rights
		opens  []string
	}{
		"nothing":       {Rights{}, nil},
		"a target":      {Rights{Calls: rules(t, "a")}, []string{"call a", "call a:one", "cast a"}},
		"one operation": {Rights{Calls: rules(t, "a:one")}, []string{"call a:one"}},
		"everyone":      {Rights{Calls: rules(t, "*")}, []string{"call a", "call a:one", "cast a", "call b"}},
		"event log":     {Rights{EventLog: true}, []string{"own log"}},
		"replay":        {Rights{Replay: true}, []string{"replay"}},
		"durable":       {Rights{Durable: true}, []string{"mailbox", "delivery count"}},
		"kv":            {Rights{KV: true}, []string{"kv", "replay", "another replay", "mailbox", "another mailbox"}},
		"spawn":         {Rights{Spawn: true}, []string{"spawn"}},
	} {
		t.Run(name, func(t *testing.T) {
			c.rights.App, c.rights.Name = "app", me
			nc := connectAs(t, eth, me, issue(t, eth, c.rights))
			open := map[string]bool{}
			for _, o := range append(c.opens, always...) {
				open[o] = true
			}
			for what, subject := range probes {
				before := nc.LastError()
				if err := nc.Publish(subject, nil); err != nil {
					t.Fatal(err)
				}
				if err := nc.Flush(); err != nil {
					t.Fatal(err)
				}
				if passed := nc.LastError() == before; passed != open[what] {
					t.Errorf("%s (%s): passed = %v, want %v", what, subject, passed, open[what])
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
		"$JS.API.DIRECT.GET." + stream, "$JS.API.STREAM.MSG.GET." + stream, "$JS.API.CONSUMER.CREATE." + stream,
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
	seed := issue(t, eth, Rights{App: "app", Name: "kid"})
	first, second := connectAs(t, eth, "kid", seed), connectAs(t, eth, "kid", seed)
	namesake := connectAs(t, eth, "kid", issue(t, eth, Rights{App: "app", Name: "kid"}))
	eth.Identities().Withdraw(seed)
	for i, nc := range []*nats.Conn{first, second} {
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

// A thrall with the kv grant has JetStream of its own, but not the buckets the runtime lives by: no
// request of it changes them, and it cannot put its own in the place of a missing one.
func TestKVGrantLeavesRuntimeStateAlone(t *testing.T) {
	eth := startWithIdentities(t)
	lord, err := eth.Conn().JetStream()
	if err != nil {
		t.Fatal(err)
	}
	nc := connectAs(t, eth, "me", issue(t, eth, Rights{App: "app", Name: "me", KV: true}))
	for _, bucket := range []string{lordlease.Bucket, singleton.Bucket, registry.Bucket, wire.DeliveryBucket} {
		stream := "KV_" + bucket
		config := func(change func(*nats.StreamConfig)) []byte {
			c := nats.StreamConfig{Name: stream, Subjects: []string{"$KV." + bucket + ".>"}, MaxMsgsPerSubject: 1}
			change(&c)
			data, err := json.Marshal(c)
			if err != nil {
				t.Fatal(err)
			}
			return data
		}
		mine := config(func(c *nats.StreamConfig) { c.MaxAge, c.Duplicates = time.Hour, time.Minute })
		forward := config(func(c *nats.StreamConfig) { c.RePublish = &nats.RePublish{Source: ">", Destination: "elsewhere.>"} })
		ask := func(subject string, body []byte) {
			if _, err := nc.Request(subject, body, 50*time.Millisecond); err == nil {
				t.Errorf("%s was answered", subject)
			}
		}

		ask("$JS.API.STREAM.CREATE."+stream, mine)
		if _, err := lord.StreamInfo(stream); !errors.Is(err, nats.ErrStreamNotFound) {
			t.Fatalf("%s: the thrall created it: %v", bucket, err)
		}
		kv, err := lord.CreateKeyValue(&nats.KeyValueConfig{Bucket: bucket})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := kv.Put("k", []byte("v")); err != nil {
			t.Fatal(err)
		}
		before, err := lord.StreamInfo(stream)
		if err != nil {
			t.Fatal(err)
		}
		ask("$JS.API.STREAM.UPDATE."+stream, mine)
		ask("$JS.API.STREAM.UPDATE."+stream, forward)
		ask("$JS.API.STREAM.MSG.DELETE."+stream, []byte(`{"seq":1}`))
		ask("$JS.API.STREAM.SNAPSHOT."+stream, []byte(`{"deliver_subject":"elsewhere"}`))
		ask("$JS.API.STREAM.PURGE."+stream, nil)
		ask("$JS.API.STREAM.DELETE."+stream, nil)
		ask("$KV."+bucket+".k", []byte("forged"))
		after, err := lord.StreamInfo(stream)
		if err != nil {
			t.Fatalf("%s is gone: %v", bucket, err)
		}
		if !reflect.DeepEqual(before.Config, after.Config) || before.State.LastSeq != after.State.LastSeq || after.State.Msgs != 1 {
			t.Errorf("%s changed:\n%+v %+v\n%+v %+v", bucket, before.Config, before.State, after.Config, after.State)
		}
	}
}

// What the grant is for works: buckets and streams of the thrall's own.
func TestKVGrantGivesJetStreamOfItsOwn(t *testing.T) {
	eth := startWithIdentities(t)
	nc := connectAs(t, eth, "me", issue(t, eth, Rights{App: "app", Name: "me", KV: true}))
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
