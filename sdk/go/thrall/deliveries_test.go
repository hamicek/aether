package thrall

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/ether"
	"github.com/hamicek/aether/internal/wire"
)

// TestMaxDeliverFromEnv: AETHER_MAX_DELIVER is read by the rule of the mailbox limits - a non-empty
// run of ASCII digits with a positive value that fits - and anything else leaves the default.
func TestMaxDeliverFromEnv(t *testing.T) {
	cases := map[string]int{"3": 3, "1": 1, "007": 7}
	for _, invalid := range []string{"", "0", "000", "-5", "+5", " 5", "5 ", "abc", "1.5", "1e3", "12abc", "0x10", "٥",
		"9223372036854775808", "99999999999999999999"} {
		cases[invalid] = wire.DefaultMaxDeliver
	}
	for value, want := range cases {
		t.Setenv(wire.EnvMaxDeliver, value)
		if got := maxDeliverFromEnv(); got != want {
			t.Errorf("%s=%q: max_deliver = %d, want %d", wire.EnvMaxDeliver, value, got, want)
		}
	}
}

// --- the ledger on its own, over a KV that can be made to fail ---

// fakeKV is a ledger bucket held in memory, whose reads and writes can be made to fail. A method
// the ledger is not expected to use panics on the nil embedded interface.
type fakeKV struct {
	nats.KeyValue
	values         map[string]string
	getErr, putErr error
	calls          int
}

func newFakeKV() *fakeKV { return &fakeKV{values: map[string]string{}} }

func (f *fakeKV) Get(key string) (nats.KeyValueEntry, error) {
	f.calls++
	if f.getErr != nil {
		return nil, f.getErr
	}
	v, ok := f.values[key]
	if !ok {
		return nil, nats.ErrKeyNotFound
	}
	return fakeEntry{value: []byte(v)}, nil
}

func (f *fakeKV) Put(key string, value []byte) (uint64, error) {
	f.calls++
	if f.putErr != nil {
		return 0, f.putErr
	}
	f.values[key] = string(value)
	return 1, nil
}

func (f *fakeKV) Delete(key string, _ ...nats.DeleteOpt) error {
	f.calls++
	delete(f.values, key)
	return nil
}

type fakeEntry struct {
	nats.KeyValueEntry
	value []byte
}

func (e fakeEntry) Value() []byte { return e.value }

// logRecord is one record a recordingLogger kept: its level, message and attributes as text.
type logRecord struct {
	level slog.Level
	msg   string
	attrs map[string]string
}

// recordingHandler keeps every record logged through it, for a test to read back.
type recordingHandler struct {
	mu      sync.Mutex
	records []logRecord
}

func (h *recordingHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *recordingHandler) Handle(_ context.Context, r slog.Record) error {
	rec := logRecord{level: r.Level, msg: r.Message, attrs: map[string]string{}}
	r.Attrs(func(a slog.Attr) bool {
		rec.attrs[a.Key] = a.Value.String()
		return true
	})
	h.mu.Lock()
	h.records = append(h.records, rec)
	h.mu.Unlock()
	return nil
}

func (h *recordingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *recordingHandler) WithGroup(string) slog.Handler      { return h }

// at returns the records logged at level, oldest first.
func (h *recordingHandler) at(level slog.Level) []logRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []logRecord
	for _, r := range h.records {
		if r.level == level {
			out = append(out, r)
		}
	}
	return out
}

func newRecordingLogger() (*slog.Logger, *recordingHandler) {
	h := &recordingHandler{}
	return slog.New(h), h
}

func fakeLedger(kv *fakeKV, maxDeliver int, log *slog.Logger) *deliveryLedger {
	return &deliveryLedger{kv: kv, prefix: "dur.q.", maxDeliver: uint64(maxDeliver), stats: &mailboxStats{}, log: log}
}

// jsMsg is a message as a pull consumer receives it, carrying the delivery metadata the server puts
// in its reply subject.
func jsMsg(delivered, streamSeq uint64) *nats.Msg {
	return &nats.Msg{
		Sub:   &nats.Subscription{},
		Reply: fmt.Sprintf("$JS.ACK.S.q.%d.%d.%d.%d.0", delivered, streamSeq, streamSeq, time.Now().UnixNano()),
	}
}

// TestDeliveryLedgerFirstDeliveryTouchesNoKV: the hot path - a cast on its first delivery - is
// decided from the message's own metadata, without a single ledger read or write.
func TestDeliveryLedgerFirstDeliveryTouchesNoKV(t *testing.T) {
	kv := newFakeKV()
	d := fakeLedger(kv, 3, discardLogger())
	turn := d.begin(jsMsg(1, 7))
	if turn.poison || turn.key != "" {
		t.Fatalf("first delivery turn = %+v, want a plain start", turn)
	}
	if kv.calls != 0 {
		t.Fatalf("the ledger was used %d times on a first delivery, want none", kv.calls)
	}
}

// TestDeliveryLedgerCountsStartsUntilPoison: each redelivery records one more handler start before
// the handler runs, a finished handler clears its count, and a cast whose recorded starts reach
// max_deliver - 1 (the uncounted first start making max_deliver) is given up.
func TestDeliveryLedgerCountsStartsUntilPoison(t *testing.T) {
	kv := newFakeKV()
	d := fakeLedger(kv, 3, discardLogger())

	turn := d.begin(jsMsg(2, 7))
	if turn.poison || turn.key != "dur.q.7" || kv.values["dur.q.7"] != "1" {
		t.Fatalf("second delivery: turn %+v, recorded %q; want start 1 recorded under dur.q.7", turn, kv.values["dur.q.7"])
	}
	// The process died in the handler: nothing cleared the count. The next delivery adds a start.
	turn = d.begin(jsMsg(3, 7))
	if turn.poison || kv.values["dur.q.7"] != "2" {
		t.Fatalf("third delivery: turn %+v, recorded %q; want start 2 recorded", turn, kv.values["dur.q.7"])
	}
	turn = d.begin(jsMsg(4, 7))
	if !turn.poison || turn.starts != 3 || turn.delivered != 4 || turn.streamSeq != 7 || turn.key != "dur.q.7" {
		t.Fatalf("fourth delivery: turn %+v, want the cast given up after 3 starts", turn)
	}
	if kv.values["dur.q.7"] != "2" {
		t.Fatalf("giving up recorded another start: %q", kv.values["dur.q.7"])
	}

	// A handler that finishes clears what was recorded for it.
	turn = d.begin(jsMsg(2, 8))
	d.finish(&turn)
	if _, ok := kv.values["dur.q.8"]; ok || turn.key != "" {
		t.Fatalf("a finished handler left its count behind: %v", kv.values)
	}
}

// TestDeliveryLedgerMaxDeliverOne: with max_deliver 1 every redelivery is given up - "give up
// whatever did not succeed the first time" - and there is no count to clear.
func TestDeliveryLedgerMaxDeliverOne(t *testing.T) {
	kv := newFakeKV()
	turn := fakeLedger(kv, 1, discardLogger()).begin(jsMsg(2, 7))
	if !turn.poison || turn.starts != 1 || turn.key != "" {
		t.Fatalf("turn = %+v, want the redelivery given up after its 1 start, with nothing recorded", turn)
	}
	if len(kv.values) != 0 {
		t.Fatalf("the ledger recorded %v for a cast given up", kv.values)
	}
}

// TestDeliveryLedgerUnreadableCountIsZero: a value that is not a count is read as none, with a
// warning, so the cast is not given up on a corrupt record.
func TestDeliveryLedgerUnreadableCountIsZero(t *testing.T) {
	kv := newFakeKV()
	kv.values["dur.q.7"] = "garbage"
	log, logs := newRecordingLogger()
	turn := fakeLedger(kv, 2, log).begin(jsMsg(5, 7))
	if turn.poison || kv.values["dur.q.7"] != "1" {
		t.Fatalf("turn = %+v, recorded %q; want the corrupt count read as 0 and start 1 recorded", turn, kv.values["dur.q.7"])
	}
	if warns := logs.at(slog.LevelWarn); len(warns) != 1 {
		t.Fatalf("warnings = %+v, want one about the unreadable count", warns)
	}
}

// TestDeliveryLedgerFailuresNeverGiveUp: a ledger that cannot be read or written lets every handler
// run, uncounted, and says so once per episode of failures rather than once per cast.
func TestDeliveryLedgerFailuresNeverGiveUp(t *testing.T) {
	kv := newFakeKV()
	kv.values["dur.q.7"] = "9" // past any threshold: only a read would give the cast up
	log, logs := newRecordingLogger()
	d := fakeLedger(kv, 3, log)

	kv.getErr = errors.New("kv read down")
	for range 3 {
		if turn := d.begin(jsMsg(9, 7)); turn.poison || turn.key != "" {
			t.Fatalf("unreadable ledger: turn %+v, want the handler to run uncounted", turn)
		}
	}
	kv.getErr, kv.putErr = nil, errors.New("kv write down")
	for range 3 {
		if turn := d.begin(jsMsg(2, 8)); turn.poison || turn.key != "" {
			t.Fatalf("unwritable ledger: turn %+v, want the handler to run uncounted", turn)
		}
	}
	if warns := logs.at(slog.LevelWarn); len(warns) != 1 {
		t.Fatalf("warnings during one failure episode = %d (%+v), want 1", len(warns), warns)
	}

	// A write that succeeds ends the episode; the next failure is warned about again.
	kv.putErr = nil
	if turn := d.begin(jsMsg(2, 8)); turn.key == "" {
		t.Fatal("a reachable ledger did not record the start")
	}
	kv.getErr = errors.New("kv read down again")
	d.begin(jsMsg(2, 9))
	if warns := logs.at(slog.LevelWarn); len(warns) != 2 {
		t.Fatalf("warnings after a second failure episode = %d, want 2", len(warns))
	}
}

// --- the ledger in the durable consumer, on a real server ---

const (
	poisonApp     = "dur"
	poisonAckWait = 500 * time.Millisecond // how soon a cast left unacknowledged by a crash comes back
)

// poisonEnv provisions what the lord would for a durable thrall - a work-queue stream, so a
// terminated or acknowledged cast leaves it - plus the thrall's consumer with a short AckWait, so a
// cast left behind by a crash is redelivered within the test.
func poisonEnv(t *testing.T, name string) (*nats.Conn, nats.JetStreamContext) {
	t.Helper()
	eth, err := ether.Start(context.Background(), ether.Config{Mode: "embedded"})
	if err != nil {
		t.Fatalf("ether.Start: %v", err)
	}
	t.Cleanup(eth.Stop)
	nc := eth.Conn()
	js, err := nc.JetStream()
	if err != nil {
		t.Fatalf("JetStream: %v", err)
	}
	if _, err := js.AddStream(&nats.StreamConfig{
		Name:      wire.Stream(poisonApp, name),
		Subjects:  []string{wire.Cast(poisonApp, name)},
		Retention: nats.WorkQueuePolicy,
		Storage:   nats.MemoryStorage,
	}); err != nil {
		t.Fatalf("AddStream: %v", err)
	}
	if _, err := js.AddConsumer(wire.Stream(poisonApp, name), &nats.ConsumerConfig{
		Durable:       name,
		AckPolicy:     nats.AckExplicitPolicy,
		AckWait:       poisonAckWait,
		FilterSubject: wire.Cast(poisonApp, name),
		DeliverPolicy: nats.DeliverAllPolicy,
	}); err != nil {
		t.Fatalf("AddConsumer: %v", err)
	}
	return nc, js
}

// publishCast stores one cast envelope carrying {"n": n} in the durable stream.
func publishCast(t *testing.T, js nats.JetStreamContext, name, op, id, trace string, n int) {
	t.Helper()
	data, err := json.Marshal(wire.Envelope{V: 1, ID: id, Trace: trace, Kind: wire.KindCast, To: name, Op: op,
		Payload: json.RawMessage(fmt.Sprintf(`{"n":%d}`, n))})
	if err != nil {
		t.Fatalf("marshal cast: %v", err)
	}
	if _, err := js.Publish(wire.Cast(poisonApp, name), data); err != nil {
		t.Fatalf("publish %s: %v", op, err)
	}
}

func castOp(t *testing.T, l *letter) string {
	var e wire.Envelope
	if err := json.Unmarshal(l.data, &e); err != nil {
		t.Errorf("unmarshal cast: %v", err)
	}
	return e.Op
}

// crash ends the consumer's goroutine from inside a handler the way a crash ends the process:
// nothing after the handler runs - no ack, no clearing of the ledger - and the server redelivers
// the cast once AckWait has run out.
func crash() { runtime.Goexit() }

// runDurable runs one life of a durable thrall's consumer: until a handler crashes (true), or
// until finished reports the work done (false).
func runDurable(t *testing.T, nc *nats.Conn, name string, log *slog.Logger, stats *mailboxStats,
	processCast func(*letter, func()), finished <-chan struct{}) (crashed bool) {
	t.Helper()
	mb := newMailbox(mailboxLimits{max: wire.DefaultMailboxMax, maxBytes: wire.DefaultMailboxMaxBytes}, stats, log)
	stop := make(chan struct{})
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		consumeDurableCast(oneLink(nc), poisonApp, name, log, stop, mb, processCast)
	}()
	select {
	case <-returned:
		return true
	case <-finished:
		close(stop)
		<-returned
		return false
	case <-time.After(10 * time.Second):
		close(stop)
		t.Fatal("the durable consumer neither crashed nor finished its work")
		return false
	}
}

// awaitStreamEmpty waits until the durable stream holds nothing: every cast acknowledged or
// terminated.
func awaitStreamEmpty(t *testing.T, js nats.JetStreamContext, name string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		si, err := js.StreamInfo(wire.Stream(poisonApp, name))
		if err != nil {
			t.Fatalf("StreamInfo: %v", err)
		}
		if si.State.Msgs == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the durable stream still holds %d casts", si.State.Msgs)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// ledgerKeys lists the counts the ledger bucket holds.
func ledgerKeys(t *testing.T, js nats.JetStreamContext) []string {
	t.Helper()
	kv, err := js.KeyValue(wire.DeliveryBucket)
	if err != nil {
		t.Fatalf("ledger bucket: %v", err)
	}
	keys, err := kv.Keys()
	if errors.Is(err, nats.ErrNoKeysFound) {
		return nil
	}
	if err != nil {
		t.Fatalf("ledger keys: %v", err)
	}
	return keys
}

// TestDurablePoisonCastGivenUp: a cast whose handler crashes the thrall every time is given up after
// max_deliver handler starts - terminated, logged and counted - while the casts fetched in the same
// batch behind it, redelivered as often as it was without ever starting, are all handled. Nothing
// is left in the stream or in the ledger.
func TestDurablePoisonCastGivenUp(t *testing.T) {
	const (
		name       = "poison"
		maxDeliver = 3
		innocents  = 4
	)
	t.Setenv(wire.EnvMaxDeliver, strconv.Itoa(maxDeliver))
	nc, js := poisonEnv(t, name)
	publishCast(t, js, name, "boom", "poison-1", "trace-poison", 0)
	for n := 1; n <= innocents; n++ {
		publishCast(t, js, name, "work", fmt.Sprintf("work-%d", n), "", n)
	}

	var (
		mu           sync.Mutex
		poisonStarts int
		handled      = map[int]int{}
		finished     = make(chan struct{})
	)
	processCast := func(l *letter, _ func()) {
		if castOp(t, l) == "boom" {
			mu.Lock()
			poisonStarts++
			mu.Unlock()
			crash()
		}
		mu.Lock()
		defer mu.Unlock()
		handled[castNumber(t, l)]++
		if len(handled) == innocents {
			select {
			case <-finished:
			default:
				close(finished)
			}
		}
	}

	log, logs := newRecordingLogger()
	stats := &mailboxStats{}
	crashes := 0
	for runDurable(t, nc, name, log, stats, processCast, finished) {
		crashes++
		if crashes > maxDeliver {
			t.Fatalf("the thrall crashed %d times on the poison cast, want it given up after %d handler starts", crashes, maxDeliver)
		}
	}
	awaitStreamEmpty(t, js, name)

	mu.Lock()
	defer mu.Unlock()
	if poisonStarts != maxDeliver || crashes != maxDeliver {
		t.Fatalf("the poison cast's handler started %d times (%d crashes), want %d", poisonStarts, crashes, maxDeliver)
	}
	for n := 1; n <= innocents; n++ {
		if handled[n] != 1 {
			t.Fatalf("innocent cast %d handled %d times, want once (handled: %v)", n, handled[n], handled)
		}
	}
	if got := stats.snapshot().PoisonTotal; got != 1 {
		t.Fatalf("poison_total = %d, want 1", got)
	}
	errs := logs.at(slog.LevelError)
	if len(errs) != 1 {
		t.Fatalf("error records = %+v, want the one poison line", errs)
	}
	rec := errs[0]
	if want := fmt.Sprintf("durable cast given up as poison after %d handler starts (max_deliver %d)", maxDeliver, maxDeliver); rec.msg != want {
		t.Fatalf("poison log = %q, want %q", rec.msg, want)
	}
	if rec.attrs["op"] != "boom" || rec.attrs["id"] != "poison-1" || rec.attrs["trace"] != "trace-poison" || rec.attrs["stream_seq"] != "1" {
		t.Fatalf("poison log attributes = %v, want op boom, id poison-1, trace trace-poison, stream_seq 1", rec.attrs)
	}
	// Each crash cost the poison cast a delivery; a stale pull of a crashed consumer may add more.
	if deliveries, err := strconv.Atoi(rec.attrs["deliveries"]); err != nil || deliveries <= maxDeliver {
		t.Fatalf("poison log deliveries = %q, want the server's count, above %d", rec.attrs["deliveries"], maxDeliver)
	}
	if keys := ledgerKeys(t, js); len(keys) != 0 {
		t.Fatalf("the ledger still holds %v, want every count cleared", keys)
	}
}

// TestDurableRedeliveredCastClearsItsCount: a cast that crashed the thrall and then succeeds within
// its max_deliver starts is handled, not given up. Its start is recorded before the handler runs -
// the handler sees it - and cleared once the handler has finished.
func TestDurableRedeliveredCastClearsItsCount(t *testing.T) {
	const (
		name       = "flaky"
		maxDeliver = 3
	)
	t.Setenv(wire.EnvMaxDeliver, strconv.Itoa(maxDeliver))
	nc, js := poisonEnv(t, name)
	publishCast(t, js, name, "flaky", "flaky-1", "", 1)
	kv := func() nats.KeyValue {
		kv, err := js.KeyValue(wire.DeliveryBucket)
		if err != nil {
			t.Errorf("ledger bucket: %v", err)
		}
		return kv
	}

	// Touched by one life of the consumer at a time; each life has ended before the next begins.
	starts, recorded := 0, ""
	finished := make(chan struct{})
	processCast := func(*letter, func()) {
		starts++
		if starts < maxDeliver {
			crash()
		}
		// The last allowed start: the uncounted first one and maxDeliver-1 recorded ones.
		if entry, err := kv().Get(poisonApp + "." + name + ".1"); err == nil {
			recorded = string(entry.Value())
		}
		close(finished)
	}
	stats := &mailboxStats{}
	for crashes := 0; runDurable(t, nc, name, discardLogger(), stats, processCast, finished); crashes++ {
		if crashes >= maxDeliver {
			t.Fatal("the cast kept crashing the thrall after it stopped failing")
		}
	}
	awaitStreamEmpty(t, js, name)

	if starts != maxDeliver {
		t.Fatalf("the cast's handler started %d times, want %d", starts, maxDeliver)
	}
	if want := strconv.Itoa(maxDeliver - 1); recorded != want {
		t.Fatalf("the ledger held %q while the handler ran, want %q recorded before it started", recorded, want)
	}
	if got := stats.snapshot().PoisonTotal; got != 0 {
		t.Fatalf("poison_total = %d, want 0", got)
	}
	if keys := ledgerKeys(t, js); len(keys) != 0 {
		t.Fatalf("the ledger still holds %v after the cast succeeded", keys)
	}
}

// TestDurableEscalatedCastClearsItsCount: a redelivered cast whose handler escalates is acknowledged
// before the process ends, and its count is cleared before that acknowledgement - the process does
// not outlive it, so nothing would clear the count afterwards.
func TestDurableEscalatedCastClearsItsCount(t *testing.T) {
	const name = "escalating"
	nc, js := poisonEnv(t, name)
	publishCast(t, js, name, "escalate", "escalate-1", "", 1)

	starts := 0 // touched by one life of the consumer at a time
	processCast := func(_ *letter, ackDurable func()) {
		starts++
		if starts == 2 { // a redelivery, so its start is recorded: escalate as processCast does
			ackDurable()
		}
		crash()
	}
	never := make(chan struct{})
	for lives := 1; lives <= 2; lives++ {
		if !runDurable(t, nc, name, discardLogger(), &mailboxStats{}, processCast, never) {
			t.Fatal("the consumer did not end in the handler")
		}
	}
	awaitStreamEmpty(t, js, name)
	if keys := ledgerKeys(t, js); len(keys) != 0 {
		t.Fatalf("the ledger still holds %v after the cast escalated", keys)
	}
}

// TestDurableLedgerUnavailableGivesNothingUp: when the ledger bucket can be neither opened nor
// created, the thrall says so once per start and gives nothing up - a cast that crashes it more
// often than max_deliver still runs on every redelivery, until it succeeds.
func TestDurableLedgerUnavailableGivesNothingUp(t *testing.T) {
	const (
		name       = "noledger"
		maxDeliver = 2
		failures   = maxDeliver + 2
	)
	t.Setenv(wire.EnvMaxDeliver, strconv.Itoa(maxDeliver))
	nc, js := poisonEnv(t, name)
	// A stream already listening on the bucket's subjects: the bucket does not exist and cannot be
	// created.
	if _, err := js.AddStream(&nats.StreamConfig{Name: "squatter", Subjects: []string{"$KV." + wire.DeliveryBucket + ".>"},
		Storage: nats.MemoryStorage}); err != nil {
		t.Fatalf("AddStream: %v", err)
	}
	publishCast(t, js, name, "flaky", "flaky-1", "", 1)

	var (
		mu       sync.Mutex
		starts   int
		finished = make(chan struct{})
	)
	processCast := func(*letter, func()) {
		mu.Lock()
		starts++
		n := starts
		mu.Unlock()
		if n <= failures {
			crash()
		}
		close(finished)
	}
	log, logs := newRecordingLogger()
	stats := &mailboxStats{}
	lives := 1
	for runDurable(t, nc, name, log, stats, processCast, finished) {
		lives++
		if lives > failures+1 {
			t.Fatal("the cast never succeeded")
		}
	}
	awaitStreamEmpty(t, js, name)

	mu.Lock()
	defer mu.Unlock()
	if starts != failures+1 {
		t.Fatalf("the cast's handler started %d times, want %d: every redelivery runs without a ledger", starts, failures+1)
	}
	if got := stats.snapshot().PoisonTotal; got != 0 {
		t.Fatalf("poison_total = %d, want 0 without a ledger", got)
	}
	if errs := logs.at(slog.LevelError); len(errs) != 0 {
		t.Fatalf("error records = %+v, want none", errs)
	}
	warns := 0
	for _, r := range logs.at(slog.LevelWarn) {
		if r.attrs["bucket"] == wire.DeliveryBucket {
			warns++
		}
	}
	if warns != lives {
		t.Fatalf("ledger warnings = %d over %d starts of the thrall, want one per start", warns, lives)
	}
}
