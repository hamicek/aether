package thrall

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/hamicek/aether/internal/identity"
	"github.com/hamicek/aether/internal/wire"
)

const (
	statusNoMore   = "204" // the end of a batch
	statusNoEvents = "404" // nothing at the asked sequence or after it
)

var errNoStorage = errors.New("the thrall has no connection to its streams")

// directRead asks for events from a sequence on. Unlike a consumer it keeps nothing on the server, so it
// does not matter how long the thrall takes over an event.
type directRead struct {
	Seq      uint64 `json:"seq"`
	Batch    int    `json:"batch"`
	MaxBytes int    `json:"max_bytes"`
}

// rebuildDirectly is Rebuild for a thrall with an identity. It reads the log by direct requests: it may
// not create a consumer (see handOverMailbox in internal/lord).
func rebuildDirectly[S any](ctx *Ctx, initial S, fold func(payload json.RawMessage, state S) (S, error), fetchWait time.Duration) (S, error) {
	state := initial
	nc := ctx.conns().storage
	if nc == nil {
		return state, errNoStorage
	}
	js, err := nc.JetStream(nats.APIPrefix(wire.StateAPI))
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

	secret, err := identity.NewSecret()
	if err != nil {
		return state, err
	}
	inbox := nc.NewInbox() + "." + secret
	answers, err := nc.SubscribeSync(inbox)
	if err != nil {
		return state, fmt.Errorf("replay: %w", err)
	}
	defer func() { _ = answers.Unsubscribe() }()
	// No more than one batch is on the way, so the requests are the limit.
	if err := answers.SetPendingLimits(-1, -1); err != nil {
		return state, fmt.Errorf("replay: %w", err)
	}

	var seq uint64 // stream sequence of the last folded event
	for {
		request, err := json.Marshal(directRead{Seq: seq + 1, Batch: replayBatch, MaxBytes: pullMaxBytes})
		if err != nil {
			return state, err
		}
		if err := nc.PublishRequest(wire.StateAPI+"DIRECT.GET."+stream, inbox, request); err != nil {
			return state, replayIncomplete(seq, last, err)
		}
		var previous uint64 // the event before this one in the batch, 0 for the first
		for {
			wait, done := context.WithTimeout(context.Background(), fetchWait)
			m, err := answers.NextMsgWithContext(wait)
			done()
			if err != nil {
				return state, replayIncomplete(seq, last, fmt.Errorf("read: %w", gaveUp(err)))
			}
			event := isEvent(m)
			if !event {
				switch status := m.Header.Get("Status"); status {
				case statusNoMore:
				case statusNoEvents:
					return state, nil // the rest was deleted meanwhile
				default:
					return state, replayIncomplete(seq, last, fmt.Errorf("the server refused to read: %s %s", status, m.Header.Get("Description")))
				}
			}
			at, err := placeOf(m)
			if err != nil {
				return state, replayIncomplete(seq, last, err)
			}
			// Each answer names the one before it, so an event lost on the way does not go unnoticed.
			if at.previous != previous {
				return state, replayIncomplete(seq, last, fmt.Errorf("event %d did not arrive", at.previous))
			}
			if !event {
				if at.pending == 0 {
					return state, nil
				}
				break
			}
			if state, err = fold(m.Data, state); err != nil {
				return state, fmt.Errorf("fold event: %w", err)
			}
			seq, previous = at.seq, at.seq
			if seq >= last {
				return state, nil
			}
		}
	}
}

// place is where in the log an answer of a direct read belongs.
type place struct {
	seq      uint64 // 0 for the end of a batch
	previous uint64 // the event sent before it in the same batch, 0 for none
	pending  uint64 // how many events follow
}

// isEvent tells an event from what the server says about the batch. Its status does not: an event may have
// been stored with a header of that name.
func isEvent(m *nats.Msg) bool { return fromServer(m, "Nats-Sequence") != "" }

// fromServer returns the value the server gave a header. It adds its own headers after those the event was
// stored with, which may have the same names: an event copied from another stream does.
func fromServer(m *nats.Msg, header string) string {
	values := m.Header.Values(header)
	if len(values) == 0 {
		return ""
	}
	return values[len(values)-1]
}

func placeOf(m *nats.Msg) (p place, err error) {
	read := func(header string, into *uint64) {
		if err == nil {
			if *into, err = strconv.ParseUint(fromServer(m, header), 10, 64); err != nil {
				err = fmt.Errorf("event metadata %s: %w", header, err)
			}
		}
	}
	if isEvent(m) {
		read("Nats-Sequence", &p.seq)
	}
	read("Nats-Last-Sequence", &p.previous)
	read("Nats-Num-Pending", &p.pending)
	return p, err
}
