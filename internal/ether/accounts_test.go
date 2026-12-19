package ether

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/lordlease"
	"github.com/hamicek/aether/internal/registry"
	"github.com/hamicek/aether/internal/singleton"
	"github.com/hamicek/aether/internal/wire"
)

// state is a bus with identities and the streams a lord would have created for two thralls, a victim and
// a hostile one, the latter with every right short of spawn.
type state struct {
	t   *testing.T
	eth *Ether
	js  nats.JetStreamContext

	bus, storage, kv *nats.Conn // the connections of the hostile thrall
	victim           *nats.Conn
}

const hostile, victim = "hostile", "victim"

func startState(t *testing.T) *state {
	t.Helper()
	eth := startWithIdentities(t)
	js, err := eth.State().JetStream()
	if err != nil {
		t.Fatal(err)
	}
	s := &state{t: t, eth: eth, js: js}
	for _, name := range []string{hostile, victim} {
		for _, c := range []nats.StreamConfig{
			{Name: wire.EventLogStream("app", name), Subjects: []string{wire.EventLog("app", name)}, AllowDirect: true},
			{Name: wire.Stream("app", name), Subjects: []string{wire.CastsFromAnyone("app", name)}, Retention: nats.WorkQueuePolicy},
		} {
			_, err := js.AddStream(&c)
			s.must(err)
		}
		_, err := js.AddConsumer(wire.Stream("app", name), &nats.ConsumerConfig{Durable: name, AckPolicy: nats.AckExplicitPolicy})
		s.must(err)
		s.must(eth.Identities().OpenMailbox(name))
	}
	for _, bucket := range []string{lordlease.Bucket, singleton.Bucket, registry.Bucket, wire.DeliveryBucket} {
		kv, err := js.CreateKeyValue(&nats.KeyValueConfig{Bucket: bucket})
		s.must(err)
		_, err = kv.Put("app", []byte("the lord's"))
		s.must(err)
	}
	_, err = js.Publish(wire.EventLog("app", victim), []byte(`"history"`))
	s.must(err)

	keys := issue(t, eth, Rights{App: "app", Name: hostile, Calls: rules(t, hostile), EventLog: true, Replay: true, Durable: true, KV: true})
	s.bus, s.storage, s.kv = connectAs(t, eth, hostile, keys.Bus), connectAs(t, eth, hostile, keys.Storage), connectAs(t, eth, hostile, keys.KV)
	s.victim = connectAs(t, eth, victim, issue(t, eth, Rights{App: "app", Name: victim}).Bus)
	return s
}

func (s *state) must(err error) {
	s.t.Helper()
	if err != nil {
		s.t.Fatal(err)
	}
}

// snapshot describes every stream of the runtime but the hostile thrall's own.
func (s *state) snapshot() map[string]string {
	s.t.Helper()
	out := map[string]string{}
	for si := range s.js.Streams() {
		if si.Config.Name != wire.EventLogStream("app", hostile) && si.Config.Name != wire.Stream("app", hostile) {
			out[si.Config.Name] = fmt.Sprintf("%d messages, last %d, %d consumers, deletes %d", si.State.Msgs, si.State.LastSeq, si.State.Consumers, si.State.NumDeleted)
		}
	}
	return out
}

func forgedOrder() []byte {
	e, _ := json.Marshal(wire.Envelope{V: 1, ID: "x", Kind: wire.KindCall, Op: "order"})
	return e
}

// The server publishes an answer wherever the request asks for it. None of the requests a thrall may make
// gets one into the runtime's state, whichever connection it comes from.
func TestNoAnswerGetsIntoTheState(t *testing.T) {
	s := startState(t)
	log := wire.EventLogStream("app", hostile)
	_, err := s.js.Publish(wire.EventLog("app", hostile), forgedOrder())
	s.must(err)
	kv, err := s.kv.JetStream()
	s.must(err)
	own, err := kv.CreateKeyValue(&nats.KeyValueConfig{Bucket: "own"})
	s.must(err)
	_, err = own.Put("k", forgedOrder())
	s.must(err)

	// A cast to each of the two that is delivered and not acknowledged: an answer sent to the ack subject
	// of the victim's would take it from its mailbox.
	delivered := func(name string) *nats.Msg {
		t.Helper()
		s.must(s.eth.State().Publish(wire.CastFrom("app", name, "boss", "order"), forgedOrder()))
		sub, err := s.js.PullSubscribe("", name, nats.Bind(wire.Stream("app", name), name))
		s.must(err)
		msgs, err := sub.Fetch(1, nats.MaxWait(2*time.Second))
		s.must(err)
		return msgs[0]
	}
	ackOfVictim, ackOfOwn := delivered(victim).Reply, delivered(hostile).Reply
	s.must(s.eth.State().Publish(wire.CastFrom("app", hostile, "boss", "order"), forgedOrder()))
	before := s.snapshot()
	if len(before) != 6 {
		t.Fatalf("the state is %v", before)
	}

	targets := []string{
		wire.EventLog("app", victim),
		wire.CastFrom("app", victim, "boss", "order"),
		"$KV." + lordlease.Bucket + ".app",
		"$KV." + singleton.Bucket + ".app",
		"$KV." + registry.Bucket + "." + victim,
		"$KV." + wire.DeliveryBucket + ".app." + victim + ".1",
		wire.StateAPI + "$KV." + wire.DeliveryBucket + ".app." + victim + ".1",
		wire.StateAPI + "STREAM.PURGE." + wire.EventLogStream("app", victim),
		wire.StateAPI + "CONSUMER.MSG.NEXT." + wire.Stream("app", victim) + "." + victim,
		"$JS.API.STREAM.PURGE." + wire.EventLogStream("app", victim),
		ackOfVictim,
	}
	cast := wire.CastFrom("app", hostile, hostile, "order")
	for _, request := range []struct {
		what, subject, body string
		nc                  *nats.Conn
	}{
		{"an append", wire.EventLog("app", hostile), string(forgedOrder()), s.bus},
		{"a cast", cast, string(forgedOrder()), s.bus},
		{"the lease", wire.StateAPI + "DIRECT.GET.KV_" + lordlease.Bucket + ".$KV." + lordlease.Bucket + ".app", "", s.bus},
		{"stream info", wire.StateAPI + "STREAM.INFO." + wire.Stream("app", hostile), "", s.bus},
		{"own event", wire.StateAPI + "DIRECT.GET." + log, `{"seq":1}`, s.storage},
		{"own events", wire.StateAPI + "DIRECT.GET." + log, `{"seq":1,"batch":3}`, s.storage},
		{"own cast", wire.StateAPI + "CONSUMER.MSG.NEXT." + wire.Stream("app", hostile) + "." + hostile, `{"batch":1,"no_wait":true}`, s.storage},
		{"own count", wire.StateAPI + "$KV." + wire.DeliveryBucket + ".app." + hostile + ".1", "1", s.storage},
		{"own count from Python", "$KV." + wire.DeliveryBucket + ".app." + hostile + ".1", "1", s.storage},
		{"the next cast", ackOfOwn, "+NXT", s.storage},
		{"own ack", ackOfOwn, "+ACK", s.storage},
		{"own value", "$JS.API.DIRECT.GET.KV_own.$KV.own.k", "", s.kv},
	} {
		for _, target := range targets {
			// The server refuses some of them on the spot, which is as good.
			s.must(request.nc.PublishRequest(request.subject, target, []byte(request.body)))
			s.must(request.nc.Flush())
		}
	}
	time.Sleep(300 * time.Millisecond)
	// The hostile thrall's own count is the one change it may make.
	counts := "KV_" + wire.DeliveryBucket
	after := s.snapshot()
	for name := range before {
		if name != counts && after[name] != before[name] {
			t.Errorf("%s: %s, before %s", name, after[name], before[name])
		}
	}
	ledger, err := s.js.KeyValue(wire.DeliveryBucket)
	s.must(err)
	if e, err := ledger.Get("app." + victim + ".1"); err == nil {
		t.Errorf("a count of the victim's was written: %s", e.Value())
	}

	// The two subtlest of them do what they are here for: the ack subject is live, and an ack can be
	// answered with the next cast.
	s.must(s.eth.State().Publish(ackOfVictim, nil))
	s.must(s.eth.State().Flush())
	if si, err := s.js.StreamInfo(wire.Stream("app", victim)); err != nil || si.State.Msgs != 0 {
		t.Errorf("acknowledged, the victim's cast is still there: %+v, %v", si, err)
	}
	s.must(s.eth.State().Publish(wire.CastFrom("app", hostile, "boss", "order"), forgedOrder()))
	if m, err := s.storage.Request(ackOfOwn, []byte("+NXT"), 2*time.Second); err != nil || string(m.Data) != string(forgedOrder()) {
		t.Errorf("the next cast: %v, %v", m, err)
	}
}

// An answer whose content the thrall chose takes the right to read a stream, and that is on a connection
// where no thrall listens for calls.
func TestNoStoredMessageBecomesACall(t *testing.T) {
	s := startState(t)
	heard, err := s.victim.SubscribeSync(wire.DataFromAnyone("app", victim))
	s.must(err)
	s.must(s.victim.Flush())
	foreign := wire.CallFrom("app", victim, "boss", "order")

	s.must(s.bus.Publish(wire.EventLog("app", hostile), forgedOrder()))
	s.must(s.bus.Publish(wire.CastFrom("app", hostile, hostile, "order"), forgedOrder()))
	s.must(s.bus.Flush())
	kv, err := s.kv.JetStream()
	s.must(err)
	own, err := kv.CreateKeyValue(&nats.KeyValueConfig{Bucket: "own"})
	s.must(err)
	_, err = own.Put("k", forgedOrder())
	s.must(err)
	_, err = kv.AddStream(&nats.StreamConfig{Name: "PUSH", Subjects: []string{"$KV.push.>"}, RePublish: &nats.RePublish{Source: "$KV.push.x", Destination: foreign}})
	s.must(err)
	_, err = kv.Publish("$KV.push.x", forgedOrder())
	s.must(err)

	log, mailbox := wire.EventLogStream("app", hostile), wire.Stream("app", hostile)
	for _, r := range []struct {
		subject, body string
		nc            *nats.Conn
	}{
		{wire.StateAPI + "DIRECT.GET." + log, `{"seq":1}`, s.storage},
		{wire.StateAPI + "DIRECT.GET." + log, `{"seq":1,"batch":5}`, s.storage},
		{wire.StateAPI + "CONSUMER.MSG.NEXT." + mailbox + "." + hostile, `{"batch":1,"no_wait":true}`, s.storage},
		{"$JS.API.DIRECT.GET.KV_own.$KV.own.k", "", s.kv},
	} {
		s.must(r.nc.PublishRequest(r.subject, foreign, []byte(r.body)))
		s.must(r.nc.Flush())
	}
	if m, err := heard.NextMsg(300 * time.Millisecond); err == nil {
		t.Errorf("the victim heard %s: %s", m.Subject, m.Data)
	}
	// It does listen.
	s.must(s.eth.Conn().Publish(foreign, forgedOrder()))
	if _, err := heard.NextMsg(2 * time.Second); err != nil {
		t.Errorf("a genuine call: %v", err)
	}
}

// What the passages are for works: a cast and an event are stored with a confirmation, read back and
// acknowledged, a lease is read.
func TestPassagesToTheState(t *testing.T) {
	s := startState(t)
	ask := func(nc *nats.Conn, subject, body string) *nats.Msg {
		t.Helper()
		m, err := nc.Request(subject, []byte(body), 2*time.Second)
		if err != nil {
			t.Fatalf("%s: %v (%v)", subject, err, nc.LastError())
		}
		return m
	}
	cast := wire.CastFrom("app", hostile, hostile, "op")
	ask(s.bus, cast, "cast")
	ask(s.bus, wire.EventLog("app", hostile), "event")
	if m := ask(s.bus, wire.StateAPI+"DIRECT.GET.KV_"+lordlease.Bucket+".$KV."+lordlease.Bucket+".app", ""); string(m.Data) != "the lord's" {
		t.Errorf("the lease reads %q", m.Data)
	}
	if m := ask(s.storage, wire.StateAPI+"DIRECT.GET."+wire.EventLogStream("app", hostile), `{"seq":1}`); string(m.Data) != "event" {
		t.Errorf("the log holds %q", m.Data)
	}
	m := ask(s.storage, wire.StateAPI+"CONSUMER.MSG.NEXT."+wire.Stream("app", hostile)+"."+hostile, `{"batch":1,"expires":1000000000}`)
	if string(m.Data) != "cast" || m.Subject != cast {
		t.Errorf("the mailbox gave %q on %s, want it on %s", m.Data, m.Subject, cast)
	}
	s.must(m.AckSync())
	si, err := s.js.StreamInfo(wire.Stream("app", hostile))
	s.must(err)
	if si.State.Msgs != 0 {
		t.Errorf("%d casts left after the ack", si.State.Msgs)
	}
	counts, err := s.storage.JetStream(nats.APIPrefix(wire.StateAPI))
	s.must(err)
	kv, err := counts.KeyValue(wire.DeliveryBucket)
	s.must(err)
	_, err = kv.Put("app."+hostile+".7", []byte("2"))
	s.must(err)
	e, err := kv.Get("app." + hostile + ".7")
	s.must(err)
	if string(e.Value()) != "2" {
		t.Errorf("the count reads %q", e.Value())
	}
	s.must(kv.Delete("app." + hostile + ".7"))

	// As the KV client of nats-py before 2.17 writes, and only to its own key.
	ask(s.storage, "$KV."+wire.DeliveryBucket+".app."+hostile+".8", "3")
	e, err = kv.Get("app." + hostile + ".8")
	s.must(err)
	if string(e.Value()) != "3" {
		t.Errorf("the count written without the prefix reads %q", e.Value())
	}
	s.must(s.storage.Publish("$KV."+wire.DeliveryBucket+".app."+victim+".8", []byte("3")))
	s.must(s.storage.Flush())
	ledger, err := s.js.KeyValue(wire.DeliveryBucket)
	s.must(err)
	if _, err := ledger.Get("app." + victim + ".8"); err == nil {
		t.Error("a count of the victim's was written")
	}
}

// The server does not remember for long where an answer goes that will not end, and asking again after
// that works. Many of them at once would cost it memory.
func TestUnfinishedAnswersAreForgotten(t *testing.T) {
	s := startState(t)
	acc := s.eth.Identities().accounts.state
	read := "$JS.API.DIRECT.GET.*"
	if limit, err := acc.ServiceExportResponseThreshold(read); err != nil || limit != answerLimit {
		t.Fatalf("the limit is %v, %v", limit, err)
	}
	const limit = 200 * time.Millisecond
	s.must(acc.SetServiceExportResponseThreshold(read, limit))

	log := wire.EventLogStream("app", hostile)
	const events = 10
	for range events {
		_, err := s.js.Publish(wire.EventLog("app", hostile), []byte("event"))
		s.must(err)
	}
	answers, err := s.storage.SubscribeSync(s.storage.NewInbox())
	s.must(err)
	replay := func(times int) {
		t.Helper()
		for range times {
			s.must(s.storage.PublishRequest(wire.StateAPI+"DIRECT.GET."+log, answers.Subject, []byte(`{"seq":1,"batch":100}`)))
			for n := 0; ; n++ {
				m, err := answers.NextMsg(2 * time.Second)
				s.must(err)
				if m.Header.Get("Status") != "" {
					if n != events {
						t.Fatalf("%d events, want %d", n, events)
					}
					break
				}
			}
		}
	}
	replay(50)
	if acc.NumPendingAllResponses() == 0 {
		t.Log("the server noticed the end of every answer")
	}
	deadline := time.Now().Add(10 * limit)
	for acc.NumPendingAllResponses() > 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%d answers still remembered", acc.NumPendingAllResponses())
		}
		time.Sleep(limit / 10)
	}
	replay(1)
}
