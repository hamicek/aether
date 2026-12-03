package thrall

// The delivery ledger keeps a durable thrall from crash-looping on a poison cast: one whose handler
// takes the process down every time it runs (a panic, an out-of-memory kill), so that the server
// redelivers it after each restart and the thrall dies on it again, forever.
//
// The server's own MaxDeliver cannot tell such a cast from the ones fetched with it. A batch is
// fetched as a whole, and when the process dies inside one cast, the server counts a delivery for
// every cast of the batch, including those whose handler never started; capping deliveries would
// give up innocent casts along with the poison one. A cast past MaxDeliver also just stays in the
// stream, where the thrall can neither log nor count it. So the thrall counts for itself, in the KV
// bucket wire.DeliveryBucket, how many times it has started the handler of a redelivered cast
// without finishing it:
//
//   - a first delivery is not counted and touches no KV at all, so the hot path stays as it was;
//   - a redelivered cast is counted when its turn comes - not when it is fetched - and the count is
//     written before its handler starts, so a crash inside the handler leaves it behind;
//   - a handler that finishes, however it ends, clears the count;
//   - a cast whose count has reached max_deliver - 1 starts, the uncounted first one making
//     max_deliver, is given up: terminated (on the work-queue stream, removed), logged and counted
//     in the heartbeat's poison_total, and its handler is not started again.
//
// A cast fetched at the tail of a batch that died has a higher delivery count but nothing in the
// ledger, so it is counted only from its first real start. The ledger never costs a message: when
// it cannot be reached, a cast's handler runs without being counted. The TS and Python SDKs keep the
// same ledger by the same rules - its keys, its values, the threshold and the log line.

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/wire"
)

// deliveryBucketConfig is the ledger bucket as the lord creates it, which a thrall reproduces when
// its lord predates the ledger. A count is normally cleared when its handler finishes; one left
// behind (a thrall gone for good, a delete that failed) expires with the bucket's max age.
func deliveryBucketConfig() *nats.KeyValueConfig {
	return &nats.KeyValueConfig{
		Bucket:  wire.DeliveryBucket,
		History: 1,
		TTL:     wire.DeliveryBucketMaxAge,
		Storage: nats.FileStorage,
	}
}

// maxDeliverFromEnv reads how many handler starts a durable cast gets before it is given up as
// poison, by the rule the mailbox limits are read with: a value that is not a positive integer is
// ignored and the default applies.
func maxDeliverFromEnv() int {
	if n, ok := positiveFromEnv(wire.EnvMaxDeliver, strconv.IntSize); ok {
		return int(n)
	}
	return wire.DefaultMaxDeliver
}

// deliveryLedger counts the handler starts of one durable thrall's redelivered casts. Only the
// durable consumer's goroutine uses it, so it needs no lock.
type deliveryLedger struct {
	kv         nats.KeyValue // nil when the bucket could be neither opened nor created: the ledger is off
	prefix     string        // "<app>.<name>.", followed by a cast's stream sequence to make its key
	maxDeliver uint64
	stats      *mailboxStats
	log        *slog.Logger

	// failing is set by a failed read or write and cleared once a cast is counted again (read, and
	// written unless given up): the failure is warned about once per such episode, not once per cast.
	failing bool
}

// openDeliveryLedger opens the ledger bucket, creating it when the lord did not. When it can do
// neither, it says so once and returns a ledger that is off: every cast's handler then runs, as it
// did before the ledger existed.
func openDeliveryLedger(js nats.JetStreamContext, app, name string, maxDeliver int, stats *mailboxStats, log *slog.Logger) *deliveryLedger {
	d := &deliveryLedger{prefix: app + "." + name + ".", maxDeliver: uint64(maxDeliver), stats: stats, log: log}
	kv, err := js.KeyValue(wire.DeliveryBucket)
	if errors.Is(err, nats.ErrBucketNotFound) {
		kv, err = js.CreateKeyValue(deliveryBucketConfig())
	}
	if err != nil {
		log.Warn("delivery ledger unavailable: a durable cast that keeps crashing the thrall will not be given up as poison",
			slog.String("bucket", wire.DeliveryBucket), slog.Any("err", err))
		return d
	}
	d.kv = kv
	return d
}

// deliveryTurn is the ledger's verdict on a cast whose turn has come.
type deliveryTurn struct {
	// key is the cast's ledger key while the ledger holds a count of it that is to be cleared: the
	// start just recorded for a handler about to run, or the count of a cast given up.
	key        string
	poison     bool   // the cast is to be given up, its handler not started
	starts     uint64 // a poison cast's handler starts, the uncounted first one included
	delivered  uint64 // the server's delivery count
	streamSeq  uint64
	maxDeliver uint64
}

// begin decides whether m's handler may start, recording the start when m is a redelivery. It is
// called once per cast, when its turn comes. A first delivery is decided without reading anything
// but m's own delivery metadata.
func (d *deliveryLedger) begin(m *nats.Msg) deliveryTurn {
	if d.kv == nil {
		return deliveryTurn{}
	}
	meta, err := m.Metadata()
	if err != nil || meta.NumDelivered <= 1 {
		return deliveryTurn{}
	}
	return d.count(meta.NumDelivered, meta.Sequence.Stream)
}

// count looks up the handler starts recorded for the redelivered cast at streamSeq and either gives
// it up or records one more. A ledger it cannot read or write lets the handler run uncounted.
func (d *deliveryLedger) count(delivered, streamSeq uint64) deliveryTurn {
	turn := deliveryTurn{delivered: delivered, streamSeq: streamSeq, maxDeliver: d.maxDeliver}
	key := d.prefix + strconv.FormatUint(streamSeq, 10)
	recorded, err := d.read(key)
	if err != nil {
		d.failed("read", err)
		return turn
	}
	if recorded >= d.maxDeliver-1 {
		d.failing = false
		turn.poison, turn.starts = true, recorded+1
		if recorded > 0 {
			turn.key = key
		}
		return turn
	}
	if _, err := d.kv.Put(key, []byte(strconv.FormatUint(recorded+1, 10))); err != nil {
		d.failed("write", err)
		return turn
	}
	d.failing = false
	turn.key = key
	return turn
}

// read returns the handler starts recorded under key: none when there is no count. A value that is
// not a count is read as none, so the cast gets its full share of starts rather than being given up
// on a corrupt record.
func (d *deliveryLedger) read(key string) (uint64, error) {
	entry, err := d.kv.Get(key)
	if errors.Is(err, nats.ErrKeyNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	n, err := strconv.ParseUint(string(entry.Value()), 10, 64)
	if err != nil {
		d.log.Warn("delivery ledger holds an unreadable count, counting the cast's starts from zero",
			slog.String("key", key), slog.String("value", string(entry.Value())))
		return 0, nil
	}
	return n, nil
}

// failed notes that the ledger could not be read or written, once per episode of failures.
func (d *deliveryLedger) failed(what string, err error) {
	if d.failing {
		return
	}
	d.failing = true
	d.log.Warn("delivery ledger "+what+" failed: durable casts run uncounted until it succeeds again", slog.Any("err", err))
}

// finish clears the start recorded for a handler that has finished. A failure only leaves a stale
// count behind, which expires with the bucket's max age.
func (d *deliveryLedger) finish(turn *deliveryTurn) {
	if turn.key == "" {
		return
	}
	if err := d.kv.Delete(turn.key); err != nil {
		d.log.Debug("delivery ledger delete failed", slog.String("key", turn.key), slog.Any("err", err))
	}
	turn.key = ""
}

// giveUp terminates a poison cast so the server never delivers it again, clears its count and logs
// and counts it. When the termination cannot be sent the cast stays unacknowledged, so the count is
// kept: the cast is given up on its next delivery instead.
func (d *deliveryLedger) giveUp(m *nats.Msg, data []byte, turn *deliveryTurn) {
	if err := m.Term(); err != nil {
		d.log.Warn("durable cast could not be terminated as poison, it is given up on its next delivery",
			slog.Uint64("stream_seq", turn.streamSeq), slog.Any("err", err))
		return
	}
	d.finish(turn)
	d.stats.poison.Add(1)
	var e wire.Envelope
	_ = json.Unmarshal(data, &e) // the log line names what it can of a cast that is not an envelope
	d.log.Error(fmt.Sprintf("durable cast given up as poison after %d handler starts (max_deliver %d)", turn.starts, turn.maxDeliver),
		slog.String("op", e.Op), slog.String("id", e.ID), slog.String("trace", e.Trace),
		slog.Uint64("stream_seq", turn.streamSeq), slog.Uint64("deliveries", turn.delivered))
}
