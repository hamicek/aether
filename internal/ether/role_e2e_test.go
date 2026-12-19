package ether

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hamicek/aether/internal/lordlease"
	"github.com/hamicek/aether/internal/natstest"
	"github.com/hamicek/aether/internal/registry"
	"github.com/hamicek/aether/internal/singleton"
	"github.com/hamicek/aether/internal/wire"
	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

// TestStartEmbeddedRoleMode drives the full start path in the least-privilege tier: the lord
// connects as the lord role (full rights - it can publish a lifecycle event), the injected URL is
// dialable, and a thrall-role client reaches the bus through it.
func TestStartEmbeddedRoleMode(t *testing.T) {
	certFile, keyFile, caFile, lordSeed, thrallSeed, operatorSeed := natstest.RoleFiles(t)
	cfg := Config{
		Mode:     "embedded",
		StoreDir: t.TempDir(),
		Security: &Security{
			Listen: fmt.Sprintf("0.0.0.0:%d", freePort(t)), TLSCert: certFile, TLSKey: keyFile, CA: caFile,
			LordNkey: lordSeed, ThrallNkey: thrallSeed, OperatorNkey: operatorSeed,
		},
	}
	eth, err := Start(context.Background(), cfg)
	if err != nil {
		t.Fatalf("start role-mode secured embedded: %v", err)
	}
	t.Cleanup(eth.Stop)

	if strings.Contains(eth.URL(), "0.0.0.0") {
		t.Fatalf("injected URL not dialable: %s", eth.URL())
	}
	// The lord has full rights: publishing a lifecycle event must succeed.
	if err := eth.Conn().Publish("aether._lord.events", []byte("x")); err != nil {
		t.Fatalf("lord publish events: %v", err)
	}

	thrallCA, thrallSeedPath := cfg.ClientCredentials(RoleThrall)
	opts, err := ClientOptions(thrallCA, thrallSeedPath)
	if err != nil {
		t.Fatalf("thrall client options: %v", err)
	}
	nc, err := nats.Connect(eth.URL(), opts...)
	if err != nil {
		t.Fatalf("thrall connect via injected URL: %v", err)
	}
	nc.Close()
}

// roleBus is a least-privilege secured server for a test, with a way to connect as each role.
type roleBus struct {
	t                                  *testing.T
	url, caFile                        string
	lordSeed, thrallSeed, operatorSeed string
}

// startRoleBus starts a secured server with the three role identities (lord, thrall, operator) and
// stops it when the test ends.
func startRoleBus(t *testing.T) *roleBus {
	t.Helper()
	certFile, keyFile, caFile, lordSeed, thrallSeed, operatorSeed := natstest.RoleFiles(t)
	sec := &Security{
		Listen: fmt.Sprintf("127.0.0.1:%d", freePort(t)), TLSCert: certFile, TLSKey: keyFile, CA: caFile,
		LordNkey: lordSeed, ThrallNkey: thrallSeed, OperatorNkey: operatorSeed,
	}
	opts, err := securedServerOptions(sec, t.TempDir())
	if err != nil {
		t.Fatalf("securedServerOptions: %v", err)
	}
	srv, err := natsserver.NewServer(opts)
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(5 * time.Second) {
		srv.Shutdown()
		t.Fatalf("server did not start")
	}
	t.Cleanup(func() { srv.Shutdown(); srv.WaitForShutdown() })
	return &roleBus{t: t, url: srv.ClientURL(), caFile: caFile,
		lordSeed: lordSeed, thrallSeed: thrallSeed, operatorSeed: operatorSeed}
}

// connect dials the bus as the identity whose nkey seed file is given, swallowing the asynchronous
// permission-violation errors a denied publish raises, and closes the connection with the test.
func (b *roleBus) connect(seed string) *nats.Conn {
	b.t.Helper()
	return b.dial(seed, func(error) {})
}

// connectRecording dials the bus like connect and records every publish the server refuses the
// connection, so a test can prove an attempt was refused by the permissions.
func (b *roleBus) connectRecording(seed string) (*nats.Conn, *deniedPublishes) {
	b.t.Helper()
	denied := &deniedPublishes{subjects: make(map[string]int), replies: make(map[string]int)}
	return b.dial(seed, denied.record), denied
}

// dial connects as the identity whose nkey seed file is given, hands every asynchronous error to
// onError, and closes the connection with the test.
func (b *roleBus) dial(seed string, onError func(error)) *nats.Conn {
	b.t.Helper()
	o, err := ClientOptions(b.caFile, seed)
	if err != nil {
		b.t.Fatalf("client options: %v", err)
	}
	o = append(o, nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) { onError(err) }))
	nc, err := nats.Connect(b.url, o...)
	if err != nil {
		b.t.Fatalf("connect: %v", err)
	}
	b.t.Cleanup(nc.Close)
	return nc
}

// The server words its refusal of a publish one way when the client may not publish to the subject
// and another when it may not ask for the reply where it did, each up to the quoted subject.
const (
	publishViolation = "Permissions Violation for Publish to "
	replyViolation   = "Permissions Violation for Publish with Reply of "
)

// deniedPublishes records the subjects the server refused a connection to publish to. A denied
// JetStream request gets no reply, so on the client it fails only by timing out, which a test
// cannot tell from a slow server or a request the server rejected for another reason. The
// violation the server reports for the publish is the proof that the permissions refused it.
type deniedPublishes struct {
	mu       sync.Mutex
	subjects map[string]int
	replies  map[string]int // refused for the subject the reply was to go to, by that subject
}

// record counts a publish the server refused by the subject it was refused for and ignores any other
// error.
func (d *deniedPublishes) record(err error) {
	if !errors.Is(err, nats.ErrPermissionViolation) {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	for violation, refused := range map[string]map[string]int{publishViolation: d.subjects, replyViolation: d.replies} {
		if _, quoted, ok := strings.Cut(err.Error(), violation); ok {
			if subject, err := strconv.Unquote(quoted); err == nil {
				refused[subject]++
			}
		}
	}
}

// count returns how many publishes to subject the server has refused so far.
func (d *deniedPublishes) count(subject string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.subjects[subject]
}

// countUnder returns how many publishes to a subject starting with prefix the server has refused
// so far.
func (d *deniedPublishes) countUnder(prefix string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	n := 0
	for subject, count := range d.subjects {
		if strings.HasPrefix(subject, prefix) {
			n += count
		}
	}
	return n
}

// countReply returns how many publishes the server has refused so far because their reply was to go
// to subject.
func (d *deniedPublishes) countReply(subject string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.replies[subject]
}

// all returns a copy of every refused subject with its count, whichever way it was refused.
func (d *deniedPublishes) all() map[string]int {
	d.mu.Lock()
	defer d.mu.Unlock()
	refused := maps.Clone(d.subjects)
	for subject, count := range d.replies {
		refused[subject] += count
	}
	return refused
}

// expect runs an attempt that must be refused and fails the test unless the server reported a
// publish violation on subject for it. The violation is reported asynchronously, after the attempt
// has returned (a denied request has waited out its MaxWait by then), so it is awaited briefly.
func (d *deniedPublishes) expect(t *testing.T, op, subject string, attempt func() error) {
	t.Helper()
	d.await(t, op, strconv.Quote(subject), func() int { return d.count(subject) }, attempt)
}

// expectUnder is expect for a request whose subject is known only up to a prefix ahead of the
// attempt, as when the client library names it after a name it generates (the ordered consumer
// behind a KV Watch). Attempts under the same prefix must not run concurrently, or one could be
// credited with the other's violation.
func (d *deniedPublishes) expectUnder(t *testing.T, op, prefix string, attempt func() error) {
	t.Helper()
	d.await(t, op, "a subject under "+strconv.Quote(prefix), func() int { return d.countUnder(prefix) }, attempt)
}

// expectReply is expect for a publish that must be refused for where its reply was to go.
func (d *deniedPublishes) expectReply(t *testing.T, op, reply string, attempt func() error) {
	t.Helper()
	d.await(t, op, "the reply to "+strconv.Quote(reply), func() int { return d.countReply(reply) }, attempt)
}

// await runs attempt and waits briefly for count to rise, failing the test if it does not.
func (d *deniedPublishes) await(t *testing.T, op, what string, count func() int, attempt func() error) {
	t.Helper()
	before := count()
	err := attempt()
	deadline := time.Now().Add(2 * time.Second)
	for count() == before {
		if time.Now().After(deadline) {
			t.Errorf("%s: no permission violation on %s (attempt returned %v), so the permissions did not refuse it", op, what, err)
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// publishAndFlush publishes a core message and waits for the server to have processed it, so a
// violation it raises has been sent by the time it returns.
func publishAndFlush(nc *nats.Conn, msg *nats.Msg) error {
	if err := nc.PublishMsg(msg); err != nil {
		return err
	}
	return nc.Flush()
}

// TestThrallRoleJetStreamAndKVIntact is the safety proof for the deny-based model: a thrall-role
// client can still do the JetStream and KV work the durable mailbox, event log and fencing rely on
// (create a stream, publish, read a KV bucket), while only the fencing WRITE it must never do is
// denied. This guards against the permission set accidentally breaking durability or fencing.
func TestThrallRoleJetStreamAndKVIntact(t *testing.T) {
	bus := startRoleBus(t)

	// The lord (full rights) provisions a fencing KV bucket and writes a lease key, as it does at runtime.
	lord := bus.connect(bus.lordSeed)
	ljs, err := lord.JetStream()
	if err != nil {
		t.Fatalf("lord JetStream: %v", err)
	}
	kv, err := ljs.CreateKeyValue(&nats.KeyValueConfig{Bucket: lordlease.Bucket})
	if err != nil {
		t.Fatalf("lord create KV %q: %v", lordlease.Bucket, err)
	}
	if _, err := kv.Put("epoch", []byte("1")); err != nil {
		t.Fatalf("lord KV put: %v", err)
	}

	thrall := bus.connect(bus.thrallSeed)
	tjs, err := thrall.JetStream(nats.MaxWait(2 * time.Second))
	if err != nil {
		t.Fatalf("thrall JetStream: %v", err)
	}

	// Positive: a thrall can create a stream and publish (durable-mailbox path) - $JS.> is allowed.
	if _, err := tjs.AddStream(&nats.StreamConfig{Name: "T", Subjects: []string{"aether.demo.x.>"}}); err != nil {
		t.Fatalf("thrall AddStream (durable path must work): %v", err)
	}
	if _, err := tjs.Publish("aether.demo.x.1", []byte("m")); err != nil {
		t.Fatalf("thrall publish to a stream subject: %v", err)
	}

	// Positive: a thrall can READ the fencing lease (fencing verification path).
	tkv, err := tjs.KeyValue(lordlease.Bucket)
	if err != nil {
		t.Fatalf("thrall open KV %q (fencing read must work): %v", lordlease.Bucket, err)
	}
	if _, err := tkv.Get("epoch"); err != nil {
		t.Fatalf("thrall KV get (fencing read must work): %v", err)
	}

	// Negative: a thrall must NOT be able to WRITE the fencing lease (that would let it reap the app).
	if _, err := tkv.Put("epoch2", []byte("2")); err == nil {
		t.Fatalf("thrall KV put to the fencing bucket should be denied, but it succeeded")
	}
}

// TestDeliveryLedgerWritableByThrallOnly proves the role matrix on the delivery ledger: a thrall
// counts handler starts there (put and delete), while an operator may read the counts but can
// neither forge one, which would have a durable thrall give a healthy cast up as poison, nor
// delete one.
func TestDeliveryLedgerWritableByThrallOnly(t *testing.T) {
	bus := startRoleBus(t)

	// The lord provisions the ledger, as it does with its first durable child.
	lord := bus.connect(bus.lordSeed)
	ljs, err := lord.JetStream()
	if err != nil {
		t.Fatalf("lord JetStream: %v", err)
	}
	lkv, err := ljs.CreateKeyValue(&nats.KeyValueConfig{Bucket: wire.DeliveryBucket})
	if err != nil {
		t.Fatalf("lord create KV %q: %v", wire.DeliveryBucket, err)
	}

	openLedger := func(nc *nats.Conn) nats.KeyValue {
		t.Helper()
		js, err := nc.JetStream(nats.MaxWait(2 * time.Second))
		if err != nil {
			t.Fatalf("JetStream: %v", err)
		}
		kv, err := js.KeyValue(wire.DeliveryBucket)
		if err != nil {
			t.Fatalf("open KV %q: %v", wire.DeliveryBucket, err)
		}
		return kv
	}

	// A thrall records a handler start, raises it and clears it again once the handler finished.
	const key = "demo.worker.7"
	tkv := openLedger(bus.connect(bus.thrallSeed))
	if _, err := tkv.Put(key, []byte("1")); err != nil {
		t.Fatalf("thrall ledger put: %v", err)
	}
	if _, err := tkv.Put(key, []byte("2")); err != nil {
		t.Fatalf("thrall ledger update: %v", err)
	}
	if err := tkv.Delete(key); err != nil {
		t.Fatalf("thrall ledger delete: %v", err)
	}
	if _, err := tkv.Put(key, []byte("1")); err != nil {
		t.Fatalf("thrall ledger put after delete: %v", err)
	}

	// An operator reads the count but writes nothing: neither a forged count nor a delete lands.
	okv := openLedger(bus.connect(bus.operatorSeed))
	if e, err := okv.Get(key); err != nil || string(e.Value()) != "1" {
		t.Fatalf("operator ledger read = %s (err %v), want the thrall's count 1", entryValue(e), err)
	}
	if _, err := okv.Put(key, []byte("4")); err == nil {
		t.Error("operator ledger put should be denied, but it succeeded")
	}
	if err := okv.Delete(key); err == nil {
		t.Error("operator ledger delete should be denied, but it succeeded")
	}
	if e, err := lkv.Get(key); err != nil || string(e.Value()) != "1" {
		t.Errorf("ledger count after the operator's attempts = %v (err %v), want the thrall's 1", entryValue(e), err)
	}
}

// TestOperatorCannotDestroyRuntimeState proves an operator cannot destroy or rewrite the streams
// the runtime keeps its state in: the four runtime KV buckets, a durable mailbox and an event log.
// Deleting, purging or reconfiguring a stream and deleting one of its messages are all refused by
// the permissions, and the lord finds every stream with its messages and configuration as it left
// them. The operator still reads the registry and stream info but cannot create a stream even of
// its own, while the lord keeps the purge its ledger cleanup (forgetDeliveries) needs and may
// delete a stream.
func TestOperatorCannotDestroyRuntimeState(t *testing.T) {
	bus := startRoleBus(t)
	const app, name = "demo", "worker"
	const key = app + "." + name + ".1"

	// The lord provisions the runtime state as it does at runtime: the KV buckets with a key each,
	// a WorkQueue mailbox and a retained event log with a message each.
	lord := bus.connect(bus.lordSeed)
	ljs, err := lord.JetStream(nats.MaxWait(2 * time.Second))
	if err != nil {
		t.Fatalf("lord JetStream: %v", err)
	}
	buckets := []string{registry.Bucket, lordlease.Bucket, singleton.Bucket, wire.DeliveryBucket}
	streams := make([]string, 0, len(buckets)+2)
	lordKV := make(map[string]nats.KeyValue, len(buckets))
	for _, bucket := range buckets {
		kv, err := ljs.CreateKeyValue(&nats.KeyValueConfig{Bucket: bucket})
		if err != nil {
			t.Fatalf("lord create KV %q: %v", bucket, err)
		}
		if _, err := kv.Put(key, []byte("1")); err != nil {
			t.Fatalf("lord KV %q put: %v", bucket, err)
		}
		lordKV[bucket] = kv
		streams = append(streams, "KV_"+bucket)
	}
	mailbox, eventLog := wire.Stream(app, name), wire.EventLogStream(app, name)
	for _, cfg := range []*nats.StreamConfig{
		{Name: mailbox, Subjects: []string{wire.Cast(app, name)}, Retention: nats.WorkQueuePolicy},
		{Name: eventLog, Subjects: []string{wire.EventLog(app, name)}, Retention: nats.LimitsPolicy},
	} {
		if _, err := ljs.AddStream(cfg); err != nil {
			t.Fatalf("lord AddStream %q: %v", cfg.Name, err)
		}
		if _, err := ljs.Publish(cfg.Subjects[0], []byte("m")); err != nil {
			t.Fatalf("lord publish to %q: %v", cfg.Name, err)
		}
		streams = append(streams, cfg.Name)
	}
	before := make(map[string]*nats.StreamInfo, len(streams))
	for _, stream := range streams {
		si, err := ljs.StreamInfo(stream)
		if err != nil {
			t.Fatalf("lord StreamInfo %q: %v", stream, err)
		}
		before[stream] = si
	}

	// A denied JetStream request gets no reply (the server only reports the violation
	// asynchronously), so the attempts wait out a short MaxWait and the streams run in parallel.
	operator, denied := bus.connectRecording(bus.operatorSeed)
	deniedJS, err := operator.JetStream(nats.MaxWait(500 * time.Millisecond))
	if err != nil {
		t.Fatalf("operator JetStream: %v", err)
	}
	type attempt struct {
		op, subject string
		do          func() error
	}
	t.Run("operator attempts", func(t *testing.T) {
		for _, stream := range streams {
			t.Run(stream, func(t *testing.T) {
				t.Parallel()
				reconfigured := before[stream].Config
				reconfigured.MaxMsgs = 1000
				// On a KV stream a message delete would fail even without the deny, as a KV stream
				// is created with DenyDelete; the permission violation is what proves the deny there.
				attempts := []attempt{
					{"delete message", "$JS.API.STREAM.MSG.DELETE." + stream, func() error { return deniedJS.DeleteMsg(stream, 1) }},
					{"purge", "$JS.API.STREAM.PURGE." + stream, func() error { return deniedJS.PurgeStream(stream) }},
					{"update", "$JS.API.STREAM.UPDATE." + stream, func() error { _, err := deniedJS.UpdateStream(&reconfigured); return err }},
					{"delete", "$JS.API.STREAM.DELETE." + stream, func() error { return deniedJS.DeleteStream(stream) }},
				}
				if bucket, ok := strings.CutPrefix(stream, "KV_"); ok {
					attempts = append(attempts, attempt{"delete KV bucket", "$JS.API.STREAM.DELETE." + stream,
						func() error { return deniedJS.DeleteKeyValue(bucket) }})
				}
				for _, a := range attempts {
					denied.expect(t, "operator "+a.op+" on "+stream, a.subject, a.do)
				}
			})
		}
	})

	// The lord finds every stream as it left it, and every KV key in place.
	for _, stream := range streams {
		si, err := ljs.StreamInfo(stream)
		if err != nil {
			t.Errorf("lord StreamInfo %q after the operator's attempts: %v", stream, err)
			continue
		}
		if si.State.Msgs != before[stream].State.Msgs {
			t.Errorf("%q holds %d messages after the operator's attempts, want %d", stream, si.State.Msgs, before[stream].State.Msgs)
		}
		if !reflect.DeepEqual(si.Config, before[stream].Config) {
			t.Errorf("%q config changed after the operator's attempts:\n got %+v\nwant %+v", stream, si.Config, before[stream].Config)
		}
	}
	for bucket, kv := range lordKV {
		if e, err := kv.Get(key); err != nil || string(e.Value()) != "1" {
			t.Errorf("KV %q key %q after the operator's attempts = %s (err %v), want 1", bucket, key, entryValue(e), err)
		}
	}

	// The operator still observes, but cannot create a stream, not even one of its own (see
	// TestOperatorCannotCreateStreams for why).
	ojs, err := operator.JetStream(nats.MaxWait(2 * time.Second))
	if err != nil {
		t.Fatalf("operator JetStream: %v", err)
	}
	if okv, err := ojs.KeyValue(registry.Bucket); err != nil {
		t.Errorf("operator open KV %q: %v", registry.Bucket, err)
	} else if e, err := okv.Get(key); err != nil || string(e.Value()) != "1" {
		t.Errorf("operator registry read = %s (err %v), want 1", entryValue(e), err)
	}
	if _, err := ojs.StreamInfo(mailbox); err != nil {
		t.Errorf("operator StreamInfo %q: %v", mailbox, err)
	}
	const ownStream = "operator_own"
	denied.expect(t, "operator AddStream "+ownStream, "$JS.API.STREAM.CREATE."+ownStream, func() error {
		_, err := deniedJS.AddStream(&nats.StreamConfig{Name: ownStream, Subjects: []string{"ops.own.>"}})
		return err
	})
	if _, err := ljs.StreamInfo(ownStream); !errors.Is(err, nats.ErrStreamNotFound) {
		t.Errorf("lord StreamInfo %q after the operator's create: err %v, want %v", ownStream, err, nats.ErrStreamNotFound)
	}

	// The lord keeps its stream administration: the subject-filtered ledger purge of
	// forgetDeliveries clears one thrall's counts and leaves another's, and a stream can be deleted.
	const otherKey = app + ".other.1"
	ledger := lordKV[wire.DeliveryBucket]
	if _, err := ledger.Put(otherKey, []byte("1")); err != nil {
		t.Fatalf("lord ledger put %q: %v", otherKey, err)
	}
	thrallCounts := "$KV." + wire.DeliveryBucket + "." + app + "." + name + ".>"
	if err := ljs.PurgeStream("KV_"+wire.DeliveryBucket, &nats.StreamPurgeRequest{Subject: thrallCounts}); err != nil {
		t.Errorf("lord filtered ledger purge: %v", err)
	}
	if _, err := ledger.Get(key); !errors.Is(err, nats.ErrKeyNotFound) {
		t.Errorf("ledger key %q after the filtered purge: err %v, want %v", key, err, nats.ErrKeyNotFound)
	}
	if _, err := ledger.Get(otherKey); err != nil {
		t.Errorf("ledger key %q outside the purge filter: %v", otherKey, err)
	}
	if err := ljs.DeleteStream(eventLog); err != nil {
		t.Errorf("lord DeleteStream %q: %v", eventLog, err)
	}
}

// TestOperatorCannotCreateStreams proves an operator cannot create a stream, and so cannot reach
// runtime state through a stream's RePublish, which the server carries out with its internal client
// outside the operator's publish permissions. One attack stream would republish into the registry
// bucket (a forged key, then a rollup that wipes the bucket), another onto LordCtl, and a stream
// created under the name of a future mailbox would be adopted by the lord with the operator's lossy
// configuration. Restoring a stream and creating a stream template, the other two ways to a new
// stream, are refused as well. The lord's registry, its LordCtl and its stream list stay as they were.
func TestOperatorCannotCreateStreams(t *testing.T) {
	bus := startRoleBus(t)

	lord := bus.connect(bus.lordSeed)
	ljs, err := lord.JetStream(nats.MaxWait(2 * time.Second))
	if err != nil {
		t.Fatalf("lord JetStream: %v", err)
	}
	registryKV, err := ljs.CreateKeyValue(&nats.KeyValueConfig{Bucket: registry.Bucket})
	if err != nil {
		t.Fatalf("lord create KV %q: %v", registry.Bucket, err)
	}
	registryKeys := []string{"demo.a", "demo.b"}
	for _, key := range registryKeys {
		if _, err := registryKV.Put(key, []byte("1")); err != nil {
			t.Fatalf("lord registry put %q: %v", key, err)
		}
	}
	lordCtl, err := lord.SubscribeSync(wire.LordCtl())
	if err != nil {
		t.Fatalf("lord subscribe %q: %v", wire.LordCtl(), err)
	}
	if err := lord.Flush(); err != nil {
		t.Fatalf("lord flush: %v", err)
	}

	operator, denied := bus.connectRecording(bus.operatorSeed)
	ojs, err := operator.JetStream(nats.MaxWait(500 * time.Millisecond))
	if err != nil {
		t.Fatalf("operator JetStream: %v", err)
	}
	const forgeSubjects, ctlSubject = "ops.evil.kv.*", "ops.evil.ctl"
	attackStreams := []*nats.StreamConfig{
		{Name: "evil_registry", Subjects: []string{forgeSubjects}, AllowRollup: true,
			RePublish: &nats.RePublish{Source: forgeSubjects, Destination: "$KV." + registry.Bucket + ".{{wildcard(1)}}"}},
		{Name: "evil_ctl", Subjects: []string{ctlSubject},
			RePublish: &nats.RePublish{Source: ctlSubject, Destination: wire.LordCtl()}},
		{Name: wire.Stream("demo", "child"), Subjects: []string{wire.Cast("demo", "child")}, MaxMsgs: 1},
	}
	// The JSON bodies of the restore and template create requests, which nats.go has no call for.
	type restoreRequest struct {
		Config nats.StreamConfig `json:"config"`
	}
	type templateRequest struct {
		Name       string             `json:"name"`
		Config     *nats.StreamConfig `json:"config"`
		MaxStreams uint32             `json:"max_streams"`
	}
	rawRequest := func(subject string, body any) func() error {
		return func() error {
			data, err := json.Marshal(body)
			if err != nil {
				return err
			}
			_, err = operator.Request(subject, data, 500*time.Millisecond)
			return err
		}
	}

	t.Run("operator attempts", func(t *testing.T) {
		for _, cfg := range attackStreams {
			t.Run("create "+cfg.Name, func(t *testing.T) {
				t.Parallel()
				denied.expect(t, "operator AddStream "+cfg.Name, "$JS.API.STREAM.CREATE."+cfg.Name, func() error {
					_, err := ojs.AddStream(cfg)
					return err
				})
			})
		}
		t.Run("restore", func(t *testing.T) {
			t.Parallel()
			const name = "evil_restore"
			subject := "$JS.API.STREAM.RESTORE." + name
			denied.expect(t, "operator restore "+name, subject,
				rawRequest(subject, restoreRequest{Config: nats.StreamConfig{Name: name, Subjects: []string{"ops.evil.restore"}}}))
		})
		t.Run("template", func(t *testing.T) {
			t.Parallel()
			const name = "evil_template"
			subject := "$JS.API.STREAM.TEMPLATE.CREATE." + name
			denied.expect(t, "operator template create "+name, subject,
				rawRequest(subject, templateRequest{Name: name, MaxStreams: 10,
					Config: &nats.StreamConfig{Subjects: []string{"ops.evil.template.*"}}}))
		})
	})

	// The operator drives every attack as it would have worked: a forged key, a rollup that would
	// leave only itself in the bucket, a command to the lord, and a publish into each template subject.
	rollup := nats.NewMsg("ops.evil.kv.rollup")
	rollup.Header.Set("Nats-Rollup", "all")
	for _, msg := range []*nats.Msg{
		{Subject: "ops.evil.kv.forged", Data: []byte("FORGED")},
		rollup,
		{Subject: ctlSubject, Data: []byte(`{"op":"forged"}`)},
		{Subject: "ops.evil.template.x", Data: []byte("x")},
	} {
		if err := publishAndFlush(operator, msg); err != nil {
			t.Fatalf("operator publish %q: %v", msg.Subject, err)
		}
	}

	if e, err := registryKV.Get("forged"); !errors.Is(err, nats.ErrKeyNotFound) {
		t.Errorf("registry key %q after the attack = %s (err %v), want %v", "forged", entryValue(e), err, nats.ErrKeyNotFound)
	}
	for _, key := range registryKeys {
		if e, err := registryKV.Get(key); err != nil || string(e.Value()) != "1" {
			t.Errorf("registry key %q after the attack = %s (err %v), want 1", key, entryValue(e), err)
		}
	}
	if msg, err := lordCtl.NextMsg(300 * time.Millisecond); !errors.Is(err, nats.ErrTimeout) {
		t.Errorf("lord received %q on %q from the operator's stream (err %v), want nothing", msgData(msg), wire.LordCtl(), err)
	}
	var streams []string
	for name := range ljs.StreamNames() {
		streams = append(streams, name)
	}
	if want := []string{"KV_" + registry.Bucket}; !reflect.DeepEqual(streams, want) {
		t.Errorf("streams after the operator's attempts = %v, want only %v", streams, want)
	}
}

// TestOperatorCannotDrainDurableMailbox proves an operator cannot take the casts out of a durable
// thrall's mailbox: binding to the thrall's durable pull consumer works (it only reads the consumer's
// info), but fetching from it, acknowledging a cast the thrall holds, deleting, pausing, resetting or
// unpinning the consumer and reconfiguring it through the legacy durable create are refused. The mailbox keeps every cast, the
// consumer keeps its configuration, and the thrall goes on fetching and acknowledging.
func TestOperatorCannotDrainDurableMailbox(t *testing.T) {
	bus := startRoleBus(t)
	const app, name, casts = "demo", "worker", 3
	mailbox, castSubject := wire.Stream(app, name), wire.Cast(app, name)

	// The lord creates the WorkQueue mailbox, as it does for a durable thrall.
	lord := bus.connect(bus.lordSeed)
	ljs, err := lord.JetStream(nats.MaxWait(2 * time.Second))
	if err != nil {
		t.Fatalf("lord JetStream: %v", err)
	}
	if _, err := ljs.AddStream(&nats.StreamConfig{Name: mailbox, Subjects: []string{castSubject}, Retention: nats.WorkQueuePolicy}); err != nil {
		t.Fatalf("lord AddStream %q: %v", mailbox, err)
	}

	// The thrall creates its durable pull consumer as the Go SDK does (consumeDurableCast).
	thrall := bus.connect(bus.thrallSeed)
	tjs, err := thrall.JetStream(nats.MaxWait(2 * time.Second))
	if err != nil {
		t.Fatalf("thrall JetStream: %v", err)
	}
	thrallSub, err := tjs.PullSubscribe(castSubject, name, nats.BindStream(mailbox), nats.DeliverAll(),
		nats.AckWait(30*time.Second), nats.MaxAckPending(512))
	if err != nil {
		t.Fatalf("thrall durable consumer: %v", err)
	}
	for i := range casts {
		if _, err := ljs.Publish(castSubject, []byte(strconv.Itoa(i))); err != nil {
			t.Fatalf("lord cast %d: %v", i, err)
		}
	}
	consumerBefore, err := ljs.ConsumerInfo(mailbox, name)
	if err != nil {
		t.Fatalf("lord ConsumerInfo: %v", err)
	}
	// The thrall holds the first cast unacknowledged, as it does while its handler runs.
	held, err := thrallSub.Fetch(1)
	if err != nil || len(held) != 1 {
		t.Fatalf("thrall fetch of the first cast = %d casts (err %v), want 1", len(held), err)
	}

	operator, denied := bus.connectRecording(bus.operatorSeed)
	ojs, err := operator.JetStream(nats.MaxWait(500 * time.Millisecond))
	if err != nil {
		t.Fatalf("operator JetStream: %v", err)
	}
	operatorSub, err := ojs.PullSubscribe(castSubject, name, nats.Bind(mailbox, name))
	if err != nil {
		t.Fatalf("operator bind to the thrall's consumer (a consumer info read): %v", err)
	}

	// The attempts are independent, so they run in parallel and the denied requests wait out
	// their MaxWait together.
	t.Run("operator attempts", func(t *testing.T) {
		t.Run("ack a held cast", func(t *testing.T) {
			t.Parallel()
			// Subscriptions are open, so an operator can learn the ack subject of a cast the thrall
			// holds; acknowledging it would remove the cast before the thrall has handled it.
			denied.expect(t, "operator ack", held[0].Reply, func() error {
				return publishAndFlush(operator, &nats.Msg{Subject: held[0].Reply, Data: []byte("+ACK")})
			})
		})
		t.Run("fetch", func(t *testing.T) {
			t.Parallel()
			denied.expect(t, "operator fetch", "$JS.API.CONSUMER.MSG.NEXT."+mailbox+"."+name, func() error {
				msgs, err := operatorSub.Fetch(casts, nats.MaxWait(500*time.Millisecond))
				if len(msgs) > 0 {
					t.Errorf("operator fetched %d casts from the thrall's consumer, want none", len(msgs))
				}
				return err
			})
		})
		t.Run("delete consumer", func(t *testing.T) {
			t.Parallel()
			denied.expect(t, "operator DeleteConsumer", "$JS.API.CONSUMER.DELETE."+mailbox+"."+name, func() error {
				return ojs.DeleteConsumer(mailbox, name)
			})
		})
		for op, body := range map[string]string{
			"PAUSE": `{"pause_until":"2099-01-01T00:00:00Z"}`,
			"RESET": `{"seq":100}`,
			"UNPIN": `{"group":"workers"}`,
		} {
			t.Run(strings.ToLower(op)+" consumer", func(t *testing.T) {
				t.Parallel()
				subject := "$JS.API.CONSUMER." + op + "." + mailbox + "." + name
				denied.expect(t, "operator consumer "+op, subject, func() error {
					_, err := operator.Request(subject, []byte(body), 500*time.Millisecond)
					return err
				})
			})
		}
		t.Run("legacy durable create", func(t *testing.T) {
			t.Parallel()
			lossy := consumerBefore.Config
			lossy.MaxDeliver = 1
			subject := "$JS.API.CONSUMER.DURABLE.CREATE." + mailbox + "." + name
			denied.expect(t, "operator legacy durable create", subject, func() error {
				data, err := json.Marshal(struct {
					Stream string              `json:"stream_name"`
					Config nats.ConsumerConfig `json:"config"`
				}{mailbox, lossy})
				if err != nil {
					return err
				}
				_, err = operator.Request(subject, data, 500*time.Millisecond)
				return err
			})
		})
	})

	// The mailbox keeps every cast and the consumer its configuration.
	if si, err := ljs.StreamInfo(mailbox); err != nil || si.State.Msgs != casts {
		t.Errorf("mailbox after the operator's attempts holds %v casts (err %v), want %d", storedMsgs(si), err, casts)
	}
	if ci, err := ljs.ConsumerInfo(mailbox, name); err != nil {
		t.Errorf("thrall's consumer after the operator's attempts: %v", err)
	} else if !reflect.DeepEqual(ci.Config, consumerBefore.Config) {
		t.Errorf("thrall's consumer config changed:\n got %+v\nwant %+v", ci.Config, consumerBefore.Config)
	}

	// The thrall is unaffected: it acknowledges the cast it held and drains the rest.
	if err := held[0].Ack(); err != nil {
		t.Errorf("thrall ack of the held cast: %v", err)
	}
	rest, err := thrallSub.Fetch(casts, nats.MaxWait(2*time.Second))
	if err != nil || len(rest) != casts-1 {
		t.Fatalf("thrall fetch of the remaining casts = %d (err %v), want %d", len(rest), err, casts-1)
	}
	for _, msg := range rest {
		if err := msg.AckSync(); err != nil {
			t.Errorf("thrall ack: %v", err)
		}
	}
	if si, err := ljs.StreamInfo(mailbox); err != nil || si.State.Msgs != 0 {
		t.Errorf("mailbox after the thrall drained it holds %v casts (err %v), want 0", storedMsgs(si), err)
	}
}

// TestOperatorCannotWriteEventLog proves an operator cannot append to a thrall's event log, which
// would replay a forged event into the thrall's state on its next init or, in a bounded log, evict
// history, while the thrall that owns the log still appends to it.
func TestOperatorCannotWriteEventLog(t *testing.T) {
	bus := startRoleBus(t)
	const app, name = "demo", "worker"
	eventLog, subject := wire.EventLogStream(app, name), wire.EventLog(app, name)

	lord := bus.connect(bus.lordSeed)
	ljs, err := lord.JetStream(nats.MaxWait(2 * time.Second))
	if err != nil {
		t.Fatalf("lord JetStream: %v", err)
	}
	if _, err := ljs.AddStream(&nats.StreamConfig{Name: eventLog, Subjects: []string{subject}, Retention: nats.LimitsPolicy}); err != nil {
		t.Fatalf("lord AddStream %q: %v", eventLog, err)
	}

	operator, denied := bus.connectRecording(bus.operatorSeed)
	denied.expect(t, "operator event append", subject, func() error {
		return publishAndFlush(operator, &nats.Msg{Subject: subject, Data: []byte(`{"forged":true}`)})
	})
	if si, err := ljs.StreamInfo(eventLog); err != nil || si.State.Msgs != 0 {
		t.Errorf("event log after the operator's append holds %v events (err %v), want 0", storedMsgs(si), err)
	}

	tjs, err := bus.connect(bus.thrallSeed).JetStream(nats.MaxWait(2 * time.Second))
	if err != nil {
		t.Fatalf("thrall JetStream: %v", err)
	}
	if _, err := tjs.Publish(subject, []byte(`{"n":1}`)); err != nil {
		t.Errorf("thrall event append: %v", err)
	}
	if si, err := ljs.StreamInfo(eventLog); err != nil || si.State.Msgs != 1 {
		t.Errorf("event log after the thrall's append holds %v events (err %v), want 1", storedMsgs(si), err)
	}
}

// TestOperatorCannotCreateConsumers proves an operator can neither create nor update a consumer. A
// push consumer is delivered by the server's internal client to the deliver subject named in the
// body of the create request, outside the operator's publish permissions, so creating one would let
// the operator deliver a message it stored in an application's KV bucket (which it may write) onto
// any subject. Three such attacks are driven as they would have worked: a spawn envelope onto LordCtl
// (the lord would run its command), a rollup into the registry bucket (it would wipe the bucket) and
// a forged lifecycle event. A pull consumer of its own, named or legacy ephemeral, which could occupy
// a mailbox's work queue, and an update of a durable thrall's consumer are refused too. So are KV Keys
// and Watch, which nats.go runs over an ordered consumer: the known limit of the deny, an operator
// tool that needs them runs with the lord identity. Each refusal is proved by the violation on its
// subject, and the lord finds nothing delivered and every consumer as it was.
func TestOperatorCannotCreateConsumers(t *testing.T) {
	bus := startRoleBus(t)
	const app, name, appBucket = "demo", "worker", "app_data"
	mailbox, castSubject := wire.Stream(app, name), wire.Cast(app, name)
	// Durable mailboxes whose thralls have not created their consumers yet, one for each attempt to
	// occupy one: the attempts run in parallel, and a WorkQueue stream takes a single unfiltered
	// consumer, so with the deny removed the first consumer created would make the second attempt fail
	// for that rather than for the permissions.
	idleNamed, idleEphemeral := wire.Stream(app, "idle_named"), wire.Stream(app, "idle_ephemeral")

	lord := bus.connect(bus.lordSeed)
	ljs, err := lord.JetStream(nats.MaxWait(2 * time.Second))
	if err != nil {
		t.Fatalf("lord JetStream: %v", err)
	}
	lordRegistry, err := registry.Open(lord)
	if err != nil {
		t.Fatalf("lord registry: %v", err)
	}
	registryKeys := []string{"a", "b"}
	for _, key := range registryKeys {
		if err := lordRegistry.Set(key, registry.Entry{Status: "ready"}); err != nil {
			t.Fatalf("lord registry set %q: %v", key, err)
		}
	}
	for _, cfg := range []*nats.StreamConfig{
		{Name: mailbox, Subjects: []string{castSubject}, Retention: nats.WorkQueuePolicy},
		{Name: idleNamed, Subjects: []string{wire.Cast(app, "idle_named")}, Retention: nats.WorkQueuePolicy},
		{Name: idleEphemeral, Subjects: []string{wire.Cast(app, "idle_ephemeral")}, Retention: nats.WorkQueuePolicy},
	} {
		if _, err := ljs.AddStream(cfg); err != nil {
			t.Fatalf("lord AddStream %q: %v", cfg.Name, err)
		}
	}
	lordCtl, err := lord.SubscribeSync(wire.LordCtl())
	if err != nil {
		t.Fatalf("lord subscribe %q: %v", wire.LordCtl(), err)
	}
	events, err := lord.SubscribeSync(wire.Events)
	if err != nil {
		t.Fatalf("lord subscribe %q: %v", wire.Events, err)
	}
	if err := lord.Flush(); err != nil {
		t.Fatalf("lord flush: %v", err)
	}

	// The thrall keeps an application bucket of its own, and its durable pull consumer, created as the
	// Go SDK does (consumeDurableCast).
	thrall := bus.connect(bus.thrallSeed)
	tjs, err := thrall.JetStream(nats.MaxWait(2 * time.Second))
	if err != nil {
		t.Fatalf("thrall JetStream: %v", err)
	}
	if _, err := tjs.CreateKeyValue(&nats.KeyValueConfig{Bucket: appBucket}); err != nil {
		t.Fatalf("thrall create KV %q: %v", appBucket, err)
	}
	if _, err := tjs.PullSubscribe(castSubject, name, nats.BindStream(mailbox), nats.DeliverAll(),
		nats.AckWait(30*time.Second), nats.MaxAckPending(512)); err != nil {
		t.Fatalf("thrall durable consumer: %v", err)
	}
	consumerBefore, err := ljs.ConsumerInfo(mailbox, name)
	if err != nil {
		t.Fatalf("lord ConsumerInfo: %v", err)
	}

	operator, denied := bus.connectRecording(bus.operatorSeed)
	ojs, err := operator.JetStream(nats.MaxWait(500 * time.Millisecond))
	if err != nil {
		t.Fatalf("operator JetStream: %v", err)
	}

	// The operator stores what its push consumers would deliver in the application bucket, each under
	// a key of its own for one consumer to filter. The rollup goes first: stored in the application
	// bucket it would wipe that bucket too, and so the messages stored after it.
	spawnSpec, err := json.Marshal(wire.SpawnSpec{Name: "evil", Cmd: "touch /tmp/aether-operator-spawned"})
	if err != nil {
		t.Fatalf("encode spawn spec: %v", err)
	}
	spawn, err := json.Marshal(wire.Envelope{V: 1, Kind: wire.KindCtl, Op: wire.OpSpawn, Payload: spawnSpec})
	if err != nil {
		t.Fatalf("encode spawn envelope: %v", err)
	}
	appKey := func(key string) string { return "$KV." + appBucket + "." + key }
	rollup := nats.NewMsg(appKey("wipe"))
	rollup.Header.Set("Nats-Rollup", "all")
	rollup.Data = []byte("WIPE")
	for _, msg := range []*nats.Msg{
		rollup,
		{Subject: appKey("spawn"), Data: spawn},
		{Subject: appKey("event"), Data: []byte(`{"v":1,"kind":"event","event":"down","name":"a","pid":1}`)},
	} {
		// A JetStream publish returns once the stream has stored the message.
		if _, err := ojs.PublishMsg(msg); err != nil {
			t.Fatalf("operator publish %q: %v", msg.Subject, err)
		}
	}
	if si, err := ljs.StreamInfo("KV_" + appBucket); err != nil || si.State.Msgs != 3 {
		t.Fatalf("application bucket holds %v messages (err %v), want the operator's 3", storedMsgs(si), err)
	}
	// A push consumer delivers only while its deliver subject has interest. The lord listens on LordCtl
	// and the events itself; for the registry, the operator subscribes to its own deliver subject.
	wipeSubject := "$KV." + registry.Bucket + ".wipe"
	if _, err := operator.SubscribeSync(wipeSubject); err != nil {
		t.Fatalf("operator subscribe %q: %v", wipeSubject, err)
	}
	if err := operator.Flush(); err != nil {
		t.Fatalf("operator flush: %v", err)
	}

	type attempt struct {
		op, subject string
		do          func() error
	}
	createConsumer := func(stream string, cfg *nats.ConsumerConfig) func() error {
		return func() error {
			_, err := ojs.AddConsumer(stream, cfg)
			return err
		}
	}
	appStream := "KV_" + appBucket
	attempts := []attempt{}
	for _, push := range []struct{ key, deliver string }{
		{"spawn", wire.LordCtl()},
		{"wipe", wipeSubject},
		{"event", wire.Events},
	} {
		consumer := "evil_" + push.key
		attempts = append(attempts, attempt{
			"push consumer onto " + push.deliver,
			"$JS.API.CONSUMER.CREATE." + appStream + "." + consumer + "." + appKey(push.key),
			createConsumer(appStream, &nats.ConsumerConfig{Name: consumer, DeliverSubject: push.deliver,
				FilterSubject: appKey(push.key), AckPolicy: nats.AckNonePolicy}),
		})
	}
	// nats.go names a durable's filter subject in the create (and update) subject.
	lossy := consumerBefore.Config
	lossy.MaxDeliver, lossy.AckWait = 1, time.Second
	updateSubject := "$JS.API.CONSUMER.CREATE." + mailbox + "." + name
	if lossy.FilterSubject != "" {
		updateSubject += "." + lossy.FilterSubject
	}
	attempts = append(attempts,
		attempt{"named pull consumer", "$JS.API.CONSUMER.CREATE." + idleNamed + ".operator_pull",
			createConsumer(idleNamed, &nats.ConsumerConfig{Name: "operator_pull", AckPolicy: nats.AckExplicitPolicy})},
		attempt{"legacy ephemeral consumer", "$JS.API.CONSUMER.CREATE." + idleEphemeral,
			createConsumer(idleEphemeral, &nats.ConsumerConfig{AckPolicy: nats.AckExplicitPolicy})},
		attempt{"durable consumer update", updateSubject, func() error {
			_, err := ojs.UpdateConsumer(mailbox, &lossy)
			return err
		}},
	)

	// The attempts are independent, so they run in parallel and the denied requests wait out their
	// MaxWait together.
	t.Run("operator attempts", func(t *testing.T) {
		for _, a := range attempts {
			t.Run(a.op, func(t *testing.T) {
				t.Parallel()
				denied.expect(t, "operator "+a.op, a.subject, a.do)
			})
		}
		// Keys and Watch name their consumer after a generated name, so their violations are matched
		// by the registry stream's prefix, one after the other.
		t.Run("registry keys and watch", func(t *testing.T) {
			t.Parallel()
			okv, err := ojs.KeyValue(registry.Bucket)
			if err != nil {
				t.Fatalf("operator open KV %q: %v", registry.Bucket, err)
			}
			// Each call is bounded on its own, so that a Keys the permissions let through cannot hang
			// the test (its watcher waits for the end of the current values, which a concurrent wipe of
			// the registry can leave it waiting for), and the time one takes is not taken from the other.
			bounded := func() (context.Context, context.CancelFunc) {
				return context.WithTimeout(context.Background(), 2*time.Second)
			}
			prefix := "$JS.API.CONSUMER.CREATE.KV_" + registry.Bucket + "."
			denied.expectUnder(t, "operator registry Keys", prefix, func() error {
				ctx, cancel := bounded()
				defer cancel()
				_, err := okv.Keys(nats.Context(ctx))
				return err
			})
			denied.expectUnder(t, "operator registry WatchAll", prefix, func() error {
				ctx, cancel := bounded()
				defer cancel()
				watcher, err := okv.WatchAll(nats.Context(ctx))
				if err == nil {
					_ = watcher.Stop()
				}
				return err
			})
		})
	})

	// Nothing reached the lord, the registry keeps its entries, and the only consumer is the thrall's,
	// with the configuration it was created with.
	if msg, err := lordCtl.NextMsg(300 * time.Millisecond); !errors.Is(err, nats.ErrTimeout) {
		t.Errorf("lord received %q on %q from the operator's consumer (err %v), want nothing", msgData(msg), wire.LordCtl(), err)
	}
	if msg, err := events.NextMsg(100 * time.Millisecond); !errors.Is(err, nats.ErrTimeout) {
		t.Errorf("lord received %q on %q from the operator's consumer (err %v), want nothing", msgData(msg), wire.Events, err)
	}
	var listed []string
	list, err := lordRegistry.List()
	for _, e := range list {
		listed = append(listed, e.Name)
	}
	if err != nil || !reflect.DeepEqual(listed, registryKeys) {
		t.Errorf("registry after the operator's attempts lists %v (err %v), want %v", listed, err, registryKeys)
	}
	for stream, want := range map[string][]string{appStream: nil, idleNamed: nil, idleEphemeral: nil, mailbox: {name}} {
		var consumers []string
		for consumer := range ljs.ConsumerNames(stream) {
			consumers = append(consumers, consumer)
		}
		if !reflect.DeepEqual(consumers, want) {
			t.Errorf("consumers of %q after the operator's attempts = %v, want %v", stream, consumers, want)
		}
	}
	if ci, err := ljs.ConsumerInfo(mailbox, name); err != nil {
		t.Errorf("thrall's consumer after the operator's attempts: %v", err)
	} else if !reflect.DeepEqual(ci.Config, consumerBefore.Config) {
		t.Errorf("thrall's consumer config changed:\n got %+v\nwant %+v", ci.Config, consumerBefore.Config)
	}
}

// TestOperatorCannotSnapshotStreams proves an operator cannot snapshot a stream. The server streams
// a snapshot's chunks through its internal client to the deliver subject named in the body of the
// request, outside the operator's publish permissions, so a snapshot of the registry delivered onto
// LordCtl would land where the operator may not publish. The request is refused on its exact subject,
// and the lord, listening on LordCtl, receives nothing.
func TestOperatorCannotSnapshotStreams(t *testing.T) {
	bus := startRoleBus(t)

	lord := bus.connect(bus.lordSeed)
	lordRegistry, err := registry.Open(lord)
	if err != nil {
		t.Fatalf("lord registry: %v", err)
	}
	if err := lordRegistry.Set("a", registry.Entry{Status: "ready"}); err != nil {
		t.Fatalf("lord registry set %q: %v", "a", err)
	}
	// The snapshot is delivered only while its deliver subject has interest, which the lord gives it.
	lordCtl, err := lord.SubscribeSync(wire.LordCtl())
	if err != nil {
		t.Fatalf("lord subscribe %q: %v", wire.LordCtl(), err)
	}
	if err := lord.Flush(); err != nil {
		t.Fatalf("lord flush: %v", err)
	}

	operator, denied := bus.connectRecording(bus.operatorSeed)
	// The JSON body of a snapshot request, which nats.go has no call for.
	body, err := json.Marshal(struct {
		DeliverSubject string `json:"deliver_subject"`
		ChunkSize      int    `json:"chunk_size"`
	}{DeliverSubject: wire.LordCtl(), ChunkSize: 1024})
	if err != nil {
		t.Fatalf("encode snapshot request: %v", err)
	}
	subject := "$JS.API.STREAM.SNAPSHOT.KV_" + registry.Bucket
	denied.expect(t, "operator snapshot of the registry", subject, func() error {
		_, err := operator.Request(subject, body, 500*time.Millisecond)
		return err
	})

	if msg, err := lordCtl.NextMsg(300 * time.Millisecond); !errors.Is(err, nats.ErrTimeout) {
		t.Errorf("lord received %q on %q from the operator's snapshot (err %v), want nothing", msgData(msg), wire.LordCtl(), err)
	}
}

// TestReplyCannotReachTheJetStreamAPI proves that nobody, the lord included, can have the answer to a
// request delivered to the JetStream API, where it would delete or purge a stream the requester may
// not touch: the server refuses the request for its reply subject.
func TestReplyCannotReachTheJetStreamAPI(t *testing.T) {
	bus := startRoleBus(t)
	lord := bus.connect(bus.lordSeed)
	ljs, err := lord.JetStream(nats.MaxWait(2 * time.Second))
	if err != nil {
		t.Fatalf("lord JetStream: %v", err)
	}
	log := provisionEventLog(t, ljs, "demo", "worker")

	for role, seed := range map[string]string{"lord": bus.lordSeed, "thrall": bus.thrallSeed, "operator": bus.operatorSeed} {
		client, denied := bus.connectRecording(seed)
		for _, request := range []string{"$JS.API.DIRECT.GET." + log, "$JS.API.STREAM.INFO." + log, wire.Cast("demo", "worker")} {
			for _, reply := range []string{"$JS.API.STREAM.DELETE." + log, "$JS.API.STREAM.PURGE." + log} {
				denied.expectReply(t, role+": "+request, reply, func() error {
					return publishAndFlush(client, &nats.Msg{Subject: request, Reply: reply, Data: []byte(`{"seq":1}`)})
				})
			}
		}
	}
	if si, err := ljs.StreamInfo(log); err != nil || si.State.Msgs != 1 {
		t.Errorf("the event log after the attempts holds %v messages (err %v), want 1", storedMsgs(si), err)
	}
}

// TestReplyStillReachesADeniedSubject is the limit of the role tier on record: outside the JetStream
// API the server does not check where a reply goes, so an operator has an answer of JetStream
// delivered to the lord's control subject and into an event log, neither of which it may publish to.
// It takes a NATS account for the runtime's state to stop it. If this test ever fails, the guarantee
// has become stronger and the documentation must follow.
func TestReplyStillReachesADeniedSubject(t *testing.T) {
	bus := startRoleBus(t)
	lord := bus.connect(bus.lordSeed)
	ljs, err := lord.JetStream(nats.MaxWait(2 * time.Second))
	if err != nil {
		t.Fatalf("lord JetStream: %v", err)
	}
	log := provisionEventLog(t, ljs, "demo", "worker")
	ctl, err := lord.SubscribeSync(wire.LordCtl())
	if err != nil {
		t.Fatalf("lord subscribe: %v", err)
	}
	if err := lord.Flush(); err != nil {
		t.Fatalf("lord flush: %v", err)
	}

	operator := bus.connect(bus.operatorSeed)
	for _, reply := range []string{wire.LordCtl(), wire.EventLog("demo", "worker")} {
		if err := publishAndFlush(operator, &nats.Msg{Subject: "$JS.API.DIRECT.GET." + log, Reply: reply, Data: []byte(`{"seq":1}`)}); err != nil {
			t.Fatalf("operator request answered to %s: %v", reply, err)
		}
	}
	if msg, err := ctl.NextMsg(2 * time.Second); err != nil || msgData(msg) != "stored" {
		t.Errorf("the lord's control subject got %q (err %v), want the stored message", msgData(msg), err)
	}
	var si *nats.StreamInfo
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if si, err = ljs.StreamInfo(log); err == nil && si.State.Msgs == 2 {
			return
		}
	}
	t.Errorf("the event log holds %v messages (err %v), want the answer added to the one stored", storedMsgs(si), err)
}

// provisionEventLog creates the event log of a thrall with one message, "stored", and returns the name
// of its stream.
func provisionEventLog(t *testing.T, js nats.JetStreamContext, app, name string) string {
	t.Helper()
	stream, subject := wire.EventLogStream(app, name), wire.EventLog(app, name)
	if _, err := js.AddStream(&nats.StreamConfig{Name: stream, Subjects: []string{subject}, AllowDirect: true}); err != nil {
		t.Fatalf("add stream %q: %v", stream, err)
	}
	if _, err := js.Publish(subject, []byte("stored")); err != nil {
		t.Fatalf("publish to %q: %v", stream, err)
	}
	return stream
}

// TestOperatorObservesRuntime proves the operator keeps what it is for under the deny list, and that
// the server refuses it nothing while it does: it reads a registry entry and stream info, lists the
// registry as aether ps does, and casts to a thrall. The listing reads the keys from the subjects the
// bucket's stream holds, with no consumer, so it is neither refused nor held up by a refused request
// waiting out its MaxWait. KV Keys and Watch are not among what the operator does: nats.go runs them
// over a consumer, which the operator may not create (see TestOperatorCannotCreateConsumers).
func TestOperatorObservesRuntime(t *testing.T) {
	bus := startRoleBus(t)
	const app, name = "demo", "worker"

	lord := bus.connect(bus.lordSeed)
	lordRegistry, err := registry.Open(lord)
	if err != nil {
		t.Fatalf("lord registry: %v", err)
	}
	for _, thrall := range []string{"a", "b", "c"} {
		if err := lordRegistry.Set(thrall, registry.Entry{Status: "ready"}); err != nil {
			t.Fatalf("lord registry set %q: %v", thrall, err)
		}
	}
	// A thrall whose key was deleted is not listed.
	ljs, err := lord.JetStream()
	if err != nil {
		t.Fatalf("lord JetStream: %v", err)
	}
	lordKV, err := ljs.KeyValue(registry.Bucket)
	if err != nil {
		t.Fatalf("lord open KV %q: %v", registry.Bucket, err)
	}
	if err := lordKV.Delete("c"); err != nil {
		t.Fatalf("lord registry delete %q: %v", "c", err)
	}

	operator, denied := bus.connectRecording(bus.operatorSeed)
	ojs, err := operator.JetStream(nats.MaxWait(300 * time.Millisecond))
	if err != nil {
		t.Fatalf("operator JetStream: %v", err)
	}
	okv, err := ojs.KeyValue(registry.Bucket)
	if err != nil {
		t.Fatalf("operator open KV %q: %v", registry.Bucket, err)
	}
	if e, err := okv.Get("a"); err != nil || !strings.Contains(string(e.Value()), `"status":"ready"`) {
		t.Errorf("operator registry Get %q = %s (err %v), want the ready entry", "a", entryValue(e), err)
	}
	if _, err := ojs.StreamInfo("KV_" + registry.Bucket); err != nil {
		t.Errorf("operator StreamInfo: %v", err)
	}

	operatorRegistry, err := registry.Open(operator)
	if err != nil {
		t.Fatalf("operator registry: %v", err)
	}
	started := time.Now()
	list, err := operatorRegistry.List()
	if took := time.Since(started); took > time.Second {
		t.Errorf("operator registry List took %v, want well under a second", took)
	}
	var listed []string
	for _, e := range list {
		listed = append(listed, e.Name)
	}
	if err != nil || !reflect.DeepEqual(listed, []string{"a", "b"}) {
		t.Errorf("operator registry List = %v (err %v), want [a b]", listed, err)
	}

	thrall := bus.connect(bus.thrallSeed)
	castSub, err := thrall.SubscribeSync(wire.Cast(app, name))
	if err != nil {
		t.Fatalf("thrall subscribe: %v", err)
	}
	if err := thrall.Flush(); err != nil { // the subscription is in place before the cast is sent
		t.Fatalf("thrall flush: %v", err)
	}
	if err := publishAndFlush(operator, &nats.Msg{Subject: wire.Cast(app, name), Data: []byte("x")}); err != nil {
		t.Fatalf("operator cast: %v", err)
	}
	if _, err := castSub.NextMsg(2 * time.Second); err != nil {
		t.Errorf("thrall did not receive the operator's cast: %v", err)
	}

	// A violation reaches the error handler asynchronously, in the order the server reported them.
	// One publish the operator is known to be refused closes the observation: once its violation has
	// arrived, any the operator caused before it has too, and it must be the only one.
	denied.expect(t, "operator publish to LordCtl", wire.LordCtl(), func() error {
		return publishAndFlush(operator, &nats.Msg{Subject: wire.LordCtl(), Data: []byte("x")})
	})
	if refused, want := denied.all(), map[string]int{wire.LordCtl(): 1}; !reflect.DeepEqual(refused, want) {
		t.Errorf("the server refused the operator %v while it only observed and cast, want only the closing %v", refused, want)
	}
}

// storedMsgs renders a stream's message count for a failure message, tolerating a missing info.
func storedMsgs(si *nats.StreamInfo) any {
	if si == nil {
		return "<none>"
	}
	return si.State.Msgs
}

// msgData renders a message's payload for a failure message, tolerating a missing message.
func msgData(msg *nats.Msg) string {
	if msg == nil {
		return "<none>"
	}
	return string(msg.Data)
}

// entryValue renders a KV entry's value for a failure message, tolerating a missing entry.
func entryValue(e nats.KeyValueEntry) string {
	if e == nil {
		return "<none>"
	}
	return string(e.Value())
}
