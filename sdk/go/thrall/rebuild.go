package thrall

// Event-sourced rebuild: a thrall Appends domain events to its retention event log and, in
// init, Rebuilds its state by replaying that log through a fold function ("log is truth, state
// is a projection"). The event log is a separate retention stream (provisioned opt-in by the
// lord), independent of the WorkQueue durable mailbox. At-least-once + replay -> the fold must
// be idempotent.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/identity"
	"github.com/hamicek/aether/internal/wire"
)

// ErrDuplicate is returned by an Append made with RejectDuplicate when the event log already
// holds an event with the same DedupKey inside its duplicate window. The stream dropped the new
// event, so nothing was written.
var ErrDuplicate = errors.New("event log already holds an event with this dedup key")

// ErrReplayIncomplete is returned by Rebuild when reading the event log stops before its end (a
// fetch timed out while events were still left to deliver, the replay consumer is gone, reading
// failed). The state folded so far is partial and must not be used: return
// the error from init, so the thrall crashes and supervision restarts it with a fresh replay.
var ErrReplayIncomplete = errors.New("event log replay incomplete")

const (
	// replayBatch is how many events Rebuild fetches from the replay consumer at once.
	replayBatch = 256
	// replayFetchWait bounds how long Rebuild waits for the next batch before it checks whether
	// the log has anything left to deliver. The fetch gives up a little sooner (see puller.fetch).
	replayFetchWait = 5 * time.Second
	// replayInactiveThreshold is how long the server keeps the ephemeral replay consumer without
	// an outstanding fetch. The server default (5 s) is shorter than a slow fold may need for a
	// whole batch, and a consumer deleted mid-replay would fail the replay.
	replayInactiveThreshold = 30 * time.Second
)

// Append persists a domain event to this thrall's event log (a JetStream publish that waits for
// the stream's ack, so the event is durable). Requires the thrall to have opted into an event
// log (manifest event_log = true), so the lord has provisioned the retention stream. Pass
// DedupKey to deduplicate the event within the stream's duplicate window; a duplicate is then a
// silent success unless RejectDuplicate is passed too, in which case it is ErrDuplicate.
func (c *Ctx) Append(event any, opts ...AppendOpt) error {
	var o appendOpts
	for _, opt := range opts {
		opt(&o)
	}
	js, err := identity.StateJetStream(c.conns().bus)
	if err != nil {
		return err
	}
	data, err := json.Marshal(event)
	if err != nil {
		return err
	}
	var pubOpts []nats.PubOpt
	if o.dedupKey != "" {
		pubOpts = append(pubOpts, nats.MsgId(o.dedupKey))
	}
	ack, err := js.Publish(wire.EventLog(c.App, c.Name), data, pubOpts...)
	if err != nil {
		return fmt.Errorf("append to event log: %w", err)
	}
	if o.rejectDuplicate && ack.Duplicate {
		return fmt.Errorf("append to event log (dedup key %q): %w", o.dedupKey, ErrDuplicate)
	}
	return nil
}

// AppendOpt configures a single Append (functional-options pattern), e.g. DedupKey.
type AppendOpt func(*appendOpts)

type appendOpts struct {
	dedupKey        string
	rejectDuplicate bool
}

// DedupKey makes an Append idempotent within the event-log stream's duplicate window: two
// Appends carrying the same key land as a single message (via the Nats-Msg-Id header), and the
// second one still reports success. Derive the key from the command so a redelivered command does
// not double-write - e.g. ctx.MsgID for the same-message case, or a domain idempotency key. See
// the command-key pattern in DESIGN.md. Add RejectDuplicate to learn that an Append was dropped.
func DedupKey(key string) AppendOpt {
	return func(o *appendOpts) { o.dedupKey = key }
}

// RejectDuplicate makes an Append that the stream dropped as a duplicate of an earlier DedupKey
// fail with ErrDuplicate instead of succeeding silently. Use it when the caller advances its own
// state by what it wrote (e.g. a hash chain over the stored events) and must not count an event
// the log does not hold. It only matters together with DedupKey: without a key the stream never
// sees a duplicate, so the option changes nothing.
func RejectDuplicate() AppendOpt {
	return func(o *appendOpts) { o.rejectDuplicate = true }
}

// Rebuild reconstructs a thrall's state by replaying its event log in order from the beginning.
// Call it from init: it reads every persisted event (DeliverAll) into fold, starting from
// `initial`, and returns the reconstructed state before normal operation begins. An empty log,
// or one whose every message retention purged, yields `initial`. The fold receives each raw event
// payload; it must be idempotent (the log is at-least-once and may be replayed). Ordering is
// stream order (single-writer = append order).
//
// The replay reads up to the log's last sequence as of the call, and also ends as soon as no
// message is left behind the one just folded, so a log whose tail was deleted (DeleteMsg) ends
// at once instead of waiting for a sequence that no longer exists. When no event arrives for 5 s,
// Rebuild asks the replay consumer whether anything is left: a log purged (or cut short) during
// the replay has nothing left and the replay is complete. Otherwise, or when reading fails,
// Rebuild returns an error wrapping ErrReplayIncomplete rather than passing the partial state off
// as complete.
func Rebuild[S any](ctx *Ctx, initial S, fold func(payload json.RawMessage, state S) (S, error)) (S, error) {
	return rebuild(ctx, initial, fold, replayFetchWait)
}

// rebuild is Rebuild with the fetch wait as a parameter, so tests of a stalled or cut-short
// replay need not sit out the production wait.
func rebuild[S any](ctx *Ctx, initial S, fold func(payload json.RawMessage, state S) (S, error), fetchWait time.Duration) (S, error) {
	state := initial
	bus := ctx.conns().bus
	if err := identity.MayReplay(bus); err != nil {
		return state, err
	}
	if identity.Of(bus) != "" {
		return rebuildDirectly(ctx, initial, fold, fetchWait)
	}
	js, err := ctx.NATS.JetStream()
	if err != nil {
		return state, err
	}
	stream := wire.EventLogStream(ctx.App, ctx.Name)
	si, err := js.StreamInfo(stream)
	if err != nil {
		return state, fmt.Errorf("event log stream %q (is event_log enabled?): %w", stream, err)
	}
	last := si.State.LastSeq
	if last == 0 || si.State.Msgs == 0 {
		return state, nil // nothing to replay: empty log, or retention purged every message
	}

	// Ephemeral consumer over the whole log; we read up to the last sequence captured above.
	sub, err := js.PullSubscribe(wire.EventLog(ctx.App, ctx.Name), "",
		nats.BindStream(stream), nats.DeliverAll(), nats.InactiveThreshold(replayInactiveThreshold))
	if err != nil {
		return state, fmt.Errorf("replay consumer: %w", err)
	}
	defer func() { _ = sub.Unsubscribe() }()

	// The log emptied between the stream info and the consumer (purged or deleted meanwhile).
	ci, err := sub.ConsumerInfo()
	if err != nil {
		return state, fmt.Errorf("replay consumer: %w", err)
	}
	if replayDrained(ci, 0) {
		return state, nil
	}

	events, err := newPuller(ctx.NATS, defaultAPI, stream, ci.Name)
	if err != nil {
		return state, fmt.Errorf("replay consumer: %w", err)
	}
	defer events.close()

	var (
		seq       uint64 // stream sequence of the last folded event
		delivered uint64 // consumer (delivery) sequence of the last folded event
	)
	for {
		wait, done := context.WithTimeout(context.Background(), fetchWait)
		msgs, err := events.fetch(wait, replayBatch)
		done()
		if errors.Is(err, nats.ErrTimeout) {
			// Nothing arrived in time. A log purged, or whose remaining tail was deleted, during
			// the replay has nothing left to deliver, although the NumPending of the events
			// already fetched still counted the removed ones: the consumer knows which it is.
			ci, infoErr := sub.ConsumerInfo()
			if infoErr != nil {
				return state, replayIncomplete(seq, last, fmt.Errorf("fetch: %w; replay consumer: %w", err, infoErr))
			}
			if replayDrained(ci, delivered) {
				return state, nil
			}
		}
		if err != nil {
			return state, replayIncomplete(seq, last, fmt.Errorf("fetch: %w", err))
		}
		for _, m := range msgs {
			// The metadata is what tells the replay where it is; without it the end is unknowable.
			meta, err := m.Metadata()
			if err != nil {
				return state, replayIncomplete(seq, last, fmt.Errorf("event metadata: %w", err))
			}
			// The consumer numbers what it delivers. An event that got lost on the way, as when the
			// connection broke, comes again only after its ack wait, behind the events that follow it.
			if meta.Sequence.Consumer != delivered+1 {
				return state, replayIncomplete(seq, last, fmt.Errorf("%d delivered events did not arrive", meta.Sequence.Consumer-delivered-1))
			}
			state, err = fold(m.Data, state)
			if err != nil {
				return state, fmt.Errorf("fold event: %w", err)
			}
			_ = m.Ack()
			seq, delivered = meta.Sequence.Stream, meta.Sequence.Consumer
			// NumPending counts the messages still behind this one (deleted ones excluded), so
			// zero means the end of the log even when its last sequence was deleted.
			if seq >= last || meta.NumPending == 0 {
				return state, nil
			}
		}
	}
}

// replayDrained reports whether the replay consumer has nothing left to deliver and has delivered
// nothing beyond the event with consumer sequence `delivered`, the last one folded (0 before the
// first). The second condition keeps an event that reached the client after its fetch gave up,
// and so was never folded, from passing the replay off as complete.
func replayDrained(ci *nats.ConsumerInfo, delivered uint64) bool {
	return ci.NumPending == 0 && ci.Delivered.Consumer == delivered
}

// replayIncomplete reports a replay that stopped at seq before reaching last, wrapping both
// ErrReplayIncomplete and the cause.
func replayIncomplete(seq, last uint64, cause error) error {
	return fmt.Errorf("%w: replayed up to seq %d of %d: %w", ErrReplayIncomplete, seq, last, cause)
}
