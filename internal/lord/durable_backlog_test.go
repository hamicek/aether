package lord

import (
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/wire"
)

// TestDurableConsumerReported proves the lord samples a durable consumer and exposes its backlog,
// its unacknowledged casts and the redelivered ones among them, on /metrics and in the registry
// entry. The scenario is built directly on JetStream (stream + durable consumer + a pull that holds
// casts without acking them, two of them redelivered) so the counts are deterministic, independent
// of a live thrall's drain timing.
func TestDurableConsumerReported(t *testing.T) {
	eth := startEmbedded(t)
	const app = "dbl"

	m := &Manifest{
		App:      app,
		Strategy: "one_for_one",
		Thralls:  []ThrallSpec{{Name: "q", Cmd: "true", Restart: "permanent", Scope: "local", Durable: true}},
	}
	l, err := New(m, eth)
	if err != nil {
		t.Fatalf("lord.New: %v", err)
	}

	// Provision the durable stream (as Start would) and the consumer (as the thrall's
	// PullSubscribe would), then enqueue casts nobody has fetched yet.
	if err := l.provisionStream(l.children[0]); err != nil {
		t.Fatalf("provisionStream: %v", err)
	}
	js, err := eth.Conn().JetStream()
	if err != nil {
		t.Fatalf("JetStream: %v", err)
	}
	stream := wire.Stream(app, "q")
	castSubj := wire.Cast(app, "q")
	if _, err := js.AddConsumer(stream, &nats.ConsumerConfig{
		Durable:       "q",
		AckPolicy:     nats.AckExplicitPolicy,
		FilterSubject: castSubj,
		DeliverPolicy: nats.DeliverAllPolicy,
	}); err != nil {
		t.Fatalf("AddConsumer: %v", err)
	}
	const published = 4
	for i := 0; i < published; i++ {
		if _, err := js.Publish(castSubj, []byte(`{"v":1,"kind":"cast","op":"inc"}`)); err != nil {
			t.Fatalf("publish: %v", err)
		}
	}

	// The consumer's num_pending settles asynchronously after the synchronous publishes (the ack
	// confirms the stream append, not the consumer's pending update). Poll the sampled metric until
	// it reaches the expected backlog rather than reading it once, which races the settle on a loaded
	// CI runner. A real regression (backlog never reported, or wrong count) still fails on the timeout.
	waitFor(t, 3*time.Second, "durable backlog to settle at the published count", func() bool {
		l.pollDurableBacklogOnce()
		v, ok := metricValue(t, scrape(t, l), `aether_durable_backlog{name="q"}`)
		return ok && v == published
	})

	// Take two casts and hand them back (as if their thrall died holding them), take them again, and
	// take one more: three delivered and unacknowledged, two of them redelivered, one left in the
	// stream.
	sub, err := js.PullSubscribe(castSubj, "q", nats.Bind(stream, "q"))
	if err != nil {
		t.Fatalf("PullSubscribe: %v", err)
	}
	fetch := func(n int) []*nats.Msg {
		t.Helper()
		msgs, err := sub.Fetch(n, nats.MaxWait(2*time.Second))
		if err != nil || len(msgs) != n {
			t.Fatalf("fetch %d: got %d (%v)", n, len(msgs), err)
		}
		return msgs
	}
	for _, msg := range fetch(2) {
		// A waited nak: the server has queued the cast for redelivery before the next pull asks.
		if err := msg.Nak(nats.AckWait(2 * time.Second)); err != nil {
			t.Fatalf("nak: %v", err)
		}
	}
	for _, msg := range fetch(2) {
		if md, err := msg.Metadata(); err != nil || md.NumDelivered != 2 {
			t.Fatalf("refetched cast metadata = %+v (%v), want a second delivery", md, err)
		}
	}
	fetch(1)

	want := map[string]float64{
		`aether_durable_backlog{name="q"}`:     1,
		`aether_durable_ack_pending{name="q"}`: 3,
		`aether_durable_redelivered{name="q"}`: 2,
	}
	waitFor(t, 3*time.Second, "durable consumer counts to settle", func() bool {
		l.pollDurableBacklogOnce()
		body := scrape(t, l)
		for series, v := range want {
			if got, ok := metricValue(t, body, series); !ok || got != v {
				return false
			}
		}
		return true
	})

	// The registry entry carries the sample with the next status write, marked durable.
	l.setStatus("q", 4242, "ready")
	e, ok, err := l.reg.Get("q")
	if err != nil || !ok {
		t.Fatalf("registry get q: ok=%v err=%v", ok, err)
	}
	if !e.Durable || e.DurableBacklog != 1 || e.DurableAckPending != 3 || e.DurableRedelivered != 2 {
		t.Errorf("registry durable = %v, backlog %d / unacked %d / redelivered %d, want true, 1/3/2",
			e.Durable, e.DurableBacklog, e.DurableAckPending, e.DurableRedelivered)
	}
}

// TestDeliveryLedgerProvisionedWithFirstDurableChild: the lord creates the delivery ledger bucket
// with its first durable child (file storage, history 1, the wire max age) and not for a thrall
// without a durable mailbox. A lord that starts over mailboxes that already exist (an upgrade of a
// running app) still creates the bucket when it is missing.
func TestDeliveryLedgerProvisionedWithFirstDurableChild(t *testing.T) {
	eth := startEmbedded(t)
	js, err := eth.Conn().JetStream()
	if err != nil {
		t.Fatalf("JetStream: %v", err)
	}
	ledgerExists := func() bool {
		t.Helper()
		_, err := js.KeyValue(wire.DeliveryBucket)
		if err != nil && !errors.Is(err, nats.ErrBucketNotFound) {
			t.Fatalf("open %s: %v", wire.DeliveryBucket, err)
		}
		return err == nil
	}
	manifest := func() *Manifest {
		return &Manifest{
			App:      "ledger",
			Strategy: "one_for_one",
			Thralls: []ThrallSpec{
				{Name: "plain", Cmd: "true", Restart: "permanent", Scope: "local"},
				{Name: "jobs", Cmd: "true", Restart: "permanent", Scope: "local", Durable: true},
			},
		}
	}

	l, err := New(manifest(), eth)
	if err != nil {
		t.Fatalf("lord.New: %v", err)
	}
	if err := l.provisionStream(l.children[0]); err != nil {
		t.Fatalf("provisionStream plain: %v", err)
	}
	if ledgerExists() {
		t.Fatal("a thrall without a durable mailbox must not provision the delivery ledger")
	}
	if err := l.provisionStreams(); err != nil {
		t.Fatalf("provisionStreams: %v", err)
	}
	if !ledgerExists() {
		t.Fatal("the delivery ledger is missing after provisioning a durable child")
	}

	kv, err := js.KeyValue(wire.DeliveryBucket)
	if err != nil {
		t.Fatalf("open %s: %v", wire.DeliveryBucket, err)
	}
	st, err := kv.Status()
	if err != nil {
		t.Fatalf("ledger status: %v", err)
	}
	if st.TTL() != wire.DeliveryBucketMaxAge || st.History() != 1 {
		t.Errorf("ledger max age %s, history %d; want %s, 1", st.TTL(), st.History(), wire.DeliveryBucketMaxAge)
	}
	if bs, ok := st.(*nats.KeyValueBucketStatus); !ok || bs.StreamInfo().Config.Storage != nats.FileStorage {
		t.Errorf("ledger is not on file storage: %+v", st)
	}

	// A new lord over the mailbox stream that is already in place recreates the missing bucket
	// rather than skipping it along with the stream.
	if err := js.DeleteKeyValue(wire.DeliveryBucket); err != nil {
		t.Fatalf("delete ledger: %v", err)
	}
	upgraded, err := New(manifest(), eth)
	if err != nil {
		t.Fatalf("lord.New (upgraded): %v", err)
	}
	if err := upgraded.provisionStreams(); err != nil {
		t.Fatalf("provisionStreams (upgraded): %v", err)
	}
	if !ledgerExists() {
		t.Fatal("a lord starting over existing mailboxes did not provision the missing delivery ledger")
	}
	// Provisioning again is a no-op, not an error.
	if err := upgraded.provisionStreams(); err != nil {
		t.Fatalf("provisionStreams again: %v", err)
	}
}

// TestDeliveryLedgerFailureDoesNotStopTheLord: a ledger the lord cannot provision (here a stream
// squatting on the bucket's name that is no KV bucket) is a warning, not a provisioning error, since
// the durable mailbox works without it. The next durable child (a dynamic spawn) tries again.
func TestDeliveryLedgerFailureDoesNotStopTheLord(t *testing.T) {
	eth := startEmbedded(t)
	js, err := eth.Conn().JetStream()
	if err != nil {
		t.Fatalf("JetStream: %v", err)
	}
	squatter := "KV_" + wire.DeliveryBucket
	if _, err := js.AddStream(&nats.StreamConfig{Name: squatter, Subjects: []string{"squat.>"}}); err != nil {
		t.Fatalf("add squatting stream: %v", err)
	}

	m := &Manifest{
		App:      "ledgerfail",
		Strategy: "one_for_one",
		Thralls:  []ThrallSpec{{Name: "jobs", Cmd: "true", Restart: "permanent", Scope: "local", Durable: true}},
	}
	l, err := New(m, eth)
	if err != nil {
		t.Fatalf("lord.New: %v", err)
	}
	if err := l.provisionStreams(); err != nil {
		t.Fatalf("provisionStreams must not fail over the delivery ledger: %v", err)
	}
	if _, err := js.StreamInfo(wire.Stream(m.App, "jobs")); err != nil {
		t.Fatalf("durable mailbox missing after a failed ledger: %v", err)
	}
	if l.deliveryLedgerReady.Load() {
		t.Fatal("the ledger is marked ready although it could not be provisioned")
	}

	if err := js.DeleteStream(squatter); err != nil {
		t.Fatalf("delete squatting stream: %v", err)
	}
	if err := l.provisionStream(l.children[0]); err != nil {
		t.Fatalf("provisionStream retry: %v", err)
	}
	if _, err := js.KeyValue(wire.DeliveryBucket); err != nil {
		t.Fatalf("the next durable child did not retry the ledger: %v", err)
	}
}

// TestNewDurableMailboxForgetsOldDeliveries: a ledger count is keyed by its cast's stream
// sequence, and a new stream numbers its casts from 1 again. When the lord creates a durable
// mailbox anew, the counts an earlier stream of the same name left behind are cleared, so they are
// never charged to an unrelated cast; a mailbox the lord finds in place keeps its counts, and so
// does every other thrall.
func TestNewDurableMailboxForgetsOldDeliveries(t *testing.T) {
	eth := startEmbedded(t)
	js, err := eth.Conn().JetStream()
	if err != nil {
		t.Fatalf("JetStream: %v", err)
	}
	m := &Manifest{
		App:      "forget",
		Strategy: "one_for_one",
		Thralls: []ThrallSpec{
			{Name: "jobs", Cmd: "true", Restart: "permanent", Scope: "local", Durable: true},
			{Name: "jobsx", Cmd: "true", Restart: "permanent", Scope: "local", Durable: true},
		},
	}
	l, err := New(m, eth)
	if err != nil {
		t.Fatalf("lord.New: %v", err)
	}
	if err := l.provisionStreams(); err != nil {
		t.Fatalf("provisionStreams: %v", err)
	}
	kv, err := js.KeyValue(wire.DeliveryBucket)
	if err != nil {
		t.Fatalf("open %s: %v", wire.DeliveryBucket, err)
	}
	const (
		jobsKey  = "forget.jobs.1"
		otherKey = "forget.jobsx.1" // a thrall whose name shares the prefix
	)
	for _, key := range []string{jobsKey, otherKey} {
		if _, err := kv.Put(key, []byte("3")); err != nil {
			t.Fatalf("put %s: %v", key, err)
		}
	}
	hasKey := func(key string) bool {
		t.Helper()
		_, err := kv.Get(key)
		if err != nil && !errors.Is(err, nats.ErrKeyNotFound) {
			t.Fatalf("get %s: %v", key, err)
		}
		return err == nil
	}

	// The mailboxes are in place: provisioning again finds them and keeps their counts.
	if err := l.provisionStreams(); err != nil {
		t.Fatalf("provisionStreams again: %v", err)
	}
	if !hasKey(jobsKey) || !hasKey(otherKey) {
		t.Fatal("provisioning over existing mailboxes cleared their ledger counts")
	}

	// The jobs mailbox is lost and created anew: its old counts go, the other thrall's stay.
	if err := js.DeleteStream(wire.Stream(m.App, "jobs")); err != nil {
		t.Fatalf("delete jobs stream: %v", err)
	}
	if err := l.provisionStream(l.children[0]); err != nil {
		t.Fatalf("provisionStream jobs: %v", err)
	}
	if hasKey(jobsKey) {
		t.Errorf("the count %s of the earlier jobs stream survived its recreation", jobsKey)
	}
	if !hasKey(otherKey) {
		t.Errorf("recreating the jobs mailbox cleared %s, another thrall's count", otherKey)
	}
}
